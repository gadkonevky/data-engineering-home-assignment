import os
import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
import logging

class MockGlueContext:
    """Mock GlueContext for local testing"""
    def __init__(self, spark):
        self.spark_session = spark

class LocalStockAnalyzer:
    """Local version of StockAnalyzer for testing without AWS Glue dependencies"""
    def __init__(self, spark_session: SparkSession, bucket_name: str = "test-bucket"):
        self.spark = spark_session
        self.bucket_name = bucket_name
        self.logger = self._setup_logger()

    def _setup_logger(self) -> logging.Logger:
        logging.basicConfig(level=logging.INFO)
        return logging.getLogger(__name__)

    def load_stock_data(self, input_path: str) -> DataFrame:
        """Load stock data from local file"""
        try:
            self.logger.info(f"Loading stock data from: {input_path}")

            df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .option("dateFormat", "yyyy-MM-dd") \
                .csv(input_path)

            df = df.withColumn("Date", df["Date"].cast("date"))

            self.logger.info(f"Successfully loaded {df.count()} rows")
            return df

        except Exception as e:
            self.logger.error(f"Error loading data: {str(e)}")
            raise

    def objective1_average_daily_return(self, df: DataFrame) -> DataFrame:
        """Compute the average daily return of all stocks for every date"""
        self.logger.info("Computing objective 1: Average daily return")

        df.createOrReplaceTempView("stocks_data")
        sql_query = """
            SELECT
                t1.Date,
                AVG(((t1.close - t2.close) / t2.close) * 100) as average_return
            FROM stocks_data t1
            JOIN stocks_data t2
                ON t1.ticker = t2.ticker
                AND t2.Date = DATE_SUB(t1.Date, 1)
            GROUP BY t1.Date
            ORDER BY t1.Date
        """
        result = self.spark.sql(sql_query)
        return result

    def objective2_highest_worth_stock(self, df: DataFrame) -> DataFrame:
        """Find stock with highest worth (closing price * volume) on average"""
        self.logger.info("Computing objective 2: Highest worth stock")

        df.createOrReplaceTempView("stocks_data")
        sql_query = """
            SELECT
                ticker,
                AVG(close * volume) as value
            FROM stocks_data
            GROUP BY ticker
            ORDER BY value DESC
            LIMIT 1
        """
        result = self.spark.sql(sql_query)
        return result

    def objective3_most_volatile_stock(self, df: DataFrame) -> DataFrame:
        """Find most volatile stock (annualized standard deviation of daily returns)"""
        self.logger.info("Computing objective 3: Most volatile stock")

        df.createOrReplaceTempView("stocks_data")
        sql_query = """
            SELECT
                t1.ticker,
                STDDEV(((t1.close - t2.close) / t2.close) * 100) * SQRT(252) as standard_deviation
            FROM stocks_data t1
            JOIN stocks_data t2
                ON t1.ticker = t2.ticker
                AND t2.Date = DATE_SUB(t1.Date, 1)
            GROUP BY t1.ticker
            ORDER BY standard_deviation DESC
            LIMIT 1
        """
        result = self.spark.sql(sql_query)
        return result

    def objective4_top_30day_returns(self, df: DataFrame) -> DataFrame:
        """Find top three 30-day return dates"""
        self.logger.info("Computing objective 4: Top three 30-day returns")

        df.createOrReplaceTempView("stocks_data")
        sql_query = """
            SELECT
                t1.ticker,
                t1.Date,
                ((t1.close - t2.close) / t2.close) * 100 as return_30_day
            FROM stocks_data t1
            JOIN stocks_data t2
                ON t1.ticker = t2.ticker
                AND t2.Date = DATE_SUB(t1.Date, 30)
            ORDER BY return_30_day DESC
            LIMIT 3
        """
        result = self.spark.sql(sql_query)
        return result

    def run_all_objectives(self, df: DataFrame) -> dict:
        """Run all objectives and return results"""
        self.logger.info("Running all objectives")

        results = {}
        results['objective1'] = self.objective1_average_daily_return(df)
        results['objective2'] = self.objective2_highest_worth_stock(df)
        results['objective3'] = self.objective3_most_volatile_stock(df)
        results['objective4'] = self.objective4_top_30day_returns(df)

        return results

    def save_results_locally(self, results: dict, output_dir: str = "tests/local_results"):
        """Save all results to local CSV files"""
        os.makedirs(output_dir, exist_ok=True)

        for objective, df_result in results.items():
            output_path = os.path.join(output_dir, f"{objective}.csv")

            self.logger.info(f"Saving {objective} results to {output_path}")

            # Save directly using Spark
            temp_path = os.path.join(output_dir, f"{objective}_tmp")

            # Write as a single CSV (coalesce to 1 partition)
            (
                df_result
                .coalesce(1)
                .write
                .option("header", "true")
                .mode("overwrite")
                .csv(temp_path)
            )

            # Move the single CSV file to the final desired name
            import shutil, glob

            part_file = glob.glob(os.path.join(temp_path, "part-*.csv"))[0]
            shutil.move(part_file, output_path)
            shutil.rmtree(temp_path)

            self.logger.info(f"Successfully saved {objective} results to {output_path}")


def main():
    """Test the stock analysis locally"""
    print("=== Starting Local Stock Analysis Test ===")

    # Create Spark session
    spark = SparkSession.builder \
        .appName("LocalStockAnalysisTest") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    try:
        # Initialize analyzer
        analyzer = LocalStockAnalyzer(spark)

        # Load stock data
        df = analyzer.load_stock_data("stocks_data.csv")

        print(f"\n=== Data Overview ===")
        df.printSchema()
        print(f"Total rows: {df.count()}")
        df.show(5)

        # Run all analysis objectives
        results = analyzer.run_all_objectives(df)

        # Display results
        print(f"\n=== Analysis Results ===")
        for objective, result_df in results.items():
            print(f"\n--- {objective.upper()} ---")
            result_df.show()

        # Save results locally
        analyzer.save_results_locally(results)

        print(f"\n=== Test Completed Successfully ===")
        print("Results saved to 'tests/local_results/' folder")

    except Exception as e:
        print(f"Test failed: {str(e)}")
        raise

    finally:
        spark.stop()

if __name__ == "__main__":
    main()