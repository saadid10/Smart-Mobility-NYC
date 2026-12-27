import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

/** Read-only baselines on the fixed validation interval; never scans test labels. */
public class Step8dVerifyBaselines {
    public static void main(String[] args) {
        if (args.length != 1) throw new IllegalArgumentException("Feature Parquet path required");
        SparkSession spark = SparkSession.builder().appName("Step8DVerifyBaselines").master("local[2]")
                .config("spark.driver.memory","2g").config("spark.sql.session.timeZone","UTC")
                .config("spark.sql.timestampType","TIMESTAMP_NTZ").config("spark.ui.enabled","false").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        try {
            Dataset<Row> val = spark.read().parquet(args[0]).where(col("year").equalTo(2026)
                    .and(col("month").equalTo(7))
                    .and(col("pickup_hour").geq(lit("2026-07-08 00:00:00")))
                    .and(col("pickup_hour").lt(lit("2026-07-20 00:00:00"))));
            for (String feature : new String[]{"lag_24h","lag_168h"}) {
                Dataset<Row> d = val.withColumn("err", col(feature).minus(col("label")));
                Row r = d.agg(count(lit(1)).alias("n"),avg(abs(col("err"))).alias("mae"),
                        sqrt(avg(pow(col("err"),2))).alias("rmse"),avg(col("err")).alias("bias"),
                        sum(pow(col("err"),2)).alias("sse"),sum(col("label")).alias("sumy"),
                        sum(pow(col("label"),2)).alias("sumy2")).first();
                long n = ((Number)r.getAs("n")).longValue();
                if (n != 75744) throw new IllegalStateException("Validation count mismatch: " + n);
                double sy = ((Number)r.getAs("sumy")).doubleValue();
                double sst = ((Number)r.getAs("sumy2")).doubleValue()-sy*sy/n;
                double r2 = 1.0-((Number)r.getAs("sse")).doubleValue()/sst;
                System.out.printf("BASELINE %s n=%d mae=%.12f rmse=%.12f r2=%.12f bias=%.12f%n",feature,n,
                        ((Number)r.getAs("mae")).doubleValue(),((Number)r.getAs("rmse")).doubleValue(),r2,
                        ((Number)r.getAs("bias")).doubleValue());
            }
        } finally { spark.stop(); }
    }
}
