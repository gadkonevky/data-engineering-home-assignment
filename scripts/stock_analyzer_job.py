import sys

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import DataFrame
import logging

class StockAnalyzer:
    def __init__(self, glue_context: GlueContext, bucket_name: str):
        self.glue_context = glue_context
        self.spark = glue_context.spark_session
        self.bucket_name = bucket_name
        self.logger = self._setup_logger()

    def _setup_logger(self) -> logging.Logger:
        logging.basicConfig(level=logging.INFO)
        return logging.getLogger(__name__)


    def load_stock_data(self, input_path: str) -> DataFrame:
        """Load stock data from S3"""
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
        """
        Objective 1: Compute the average daily return of all stocks for every date
        Formula: Daily Return = ((Current Price - Previous Price) / Previous Price) * 100
        This calculates the percentage change from previous day's closing price
        Then averages all stocks' daily returns for each date
        """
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
        """
        Objective 2: Which stock was traded with the highest worth (closing price * volume) on average
        Formula: Trading Worth = Closing Price * Volume
        This represents the total dollar value traded for that stock on a given day
        Then calculate the average trading worth across all days for each stock
        """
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
        """
        Objective 3: Which stock was the most volatile (annualized standard deviation of daily returns)
        Formula: Daily Return = ((Current Price - Previous Price) / Previous Price) * 100
        Volatility = Standard Deviation of Daily Returns
        Annualized Volatility = Daily Volatility * SQRT(252)
        252 = typical number of trading days in a year
        SQRT(252) ≈ 15.87, scales daily volatility to annual volatility
        """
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
        """
        Objective 4: Top three 30-day return dates (% increase compared to 30 days prior)
        Formula: 30-Day Return = ((Current Price - Price 30 Days Ago) / Price 30 Days Ago) * 100
        This calculates the percentage change over a 30-day period
        We find the top 3 ticker-date combinations with highest 30-day returns
        """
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

    def save_results_to_s3(self, results: dict):
        """Save all results to S3"""
        for objective, df_result in results.items():
            output_path = f"s3://{self.bucket_name}/results/{objective}/"

            self.logger.info(f"Saving {objective} results to {output_path}")

            df_result.coalesce(1) \
                .write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv(output_path)

            self.logger.info(f"Successfully saved {objective} results")

def main():
    # Get job arguments
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'bucket-name'])

    # Initialize Spark and Glue contexts
    sc = SparkContext()
    glueContext = GlueContext(sc)
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    # Get bucket name from arguments
    bucket_name = args['bucket_name']

    # Initialize analyzer
    analyzer = StockAnalyzer(glueContext, bucket_name)

    try:
        # Load stock data from S3
        input_path = f"s3://{bucket_name}/input/stocks_data.csv"
        df = analyzer.load_stock_data(input_path)

        # Run all analysis objectives
        results = analyzer.run_all_objectives(df)

        # Save results to S3
        analyzer.save_results_to_s3(results)

        analyzer.logger.info("Stock analysis job completed successfully")

    except Exception as e:
        analyzer.logger.error(f"Job failed: {str(e)}")
        raise

    finally:
        job.commit()

if __name__ == "__main__":
    main()