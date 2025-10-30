package databricks;

import org.apache.spark.sql.*;

import static org.apache.spark.sql.functions.*;

public class Main {
    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Technical test")
                .master("local[*]")
                .getOrCreate();

        Dataset<Row> dfBankCSV = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .option("sep", ",")
                .csv("bank.csv");

        System.out.println("1) What is the age range, which contract the most loans?:");
        Dataset<Row> dfAgeRangeLoans = dfBankCSV.withColumn("age_range", when(col("age").lt(25), "18-24")
                .when(col("age").between(25, 35), "25-35")
                .when(col("age").between(36, 45), "36-35")
                .when(col("age").between(46, 60), "46-60")
                .when(col("age").gt(60), "60+"))
                .filter(col("loan").equalTo("yes"))
                .groupBy("age_range")
                .count()
                .orderBy(col("count").desc());
        dfAgeRangeLoans.show(false);

        System.out.println("2) What is the age range and marital status that has more money in the accounts?:");
        Dataset<Row> dfAgeMaritalBalance = dfBankCSV.withColumn("age_range", when(col("age").lt(25), "18-24")
                .when(col("age").between(25, 35), "25-35")
                .when(col("age").between(36, 45), "36-35")
                .when(col("age").between(46, 60), "46-60")
                .when(col("age").gt(60), "60+"))
                .groupBy("age_range", "marital")
                .agg(sum("balance").alias("total_balance"))
                .orderBy(col("total_balance").desc());
        dfAgeMaritalBalance.show(false);

        System.out.println("3) What is the most common way of contacting clients, between 25-35 years old?:");
        Dataset<Row> dfContact25to35 = dfBankCSV.filter(col("age").between(25, 35))
                .groupBy("contact")
                .count()
                .orderBy(col("count").desc());
        dfContact25to35.show(false);

        System.out.println("4) What is the average, maximum and minimum balance for each type of campaign, taking\n" +
                "into account their marital status and profession?:");
        Dataset<Row> dfCampaignBalanceStats = dfBankCSV.groupBy("campaign", "marital", "job")
                .agg(
                        avg("balance").alias("avg_balance"),
                        max("balance").alias("max_balance"),
                        min("balance").alias("min_balance")
                )
                .orderBy("campaign", "marital", "job");
        dfCampaignBalanceStats.show(false);

        System.out.println("5) What is the most common type of job, among those who are married (job=married), who\n" +
                "have their own house (housing=yes), and who have more than 1,200€ in the account and\n" +
                "who are from campaign 3?:");
        Dataset<Row> dfCommonJobMarriedHousing = dfBankCSV.filter(col("marital").equalTo("married")
                        .and(col("housing").equalTo("yes"))
                        .and(col("balance").gt(1200))
                        .and(col("campaign").equalTo(3)))
                .groupBy("job")
                .count()
                .orderBy(col("count").desc());
        dfCommonJobMarriedHousing.show(false);

        spark.stop();

    }
}