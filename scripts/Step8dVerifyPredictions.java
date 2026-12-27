import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

/** Read-only validation metrics from exported Colab Parquet; never reads test rows. */
public class Step8dVerifyPredictions {
    public static void main(String[] args) {
        if (args.length == 0) throw new IllegalArgumentException("Validation Parquet paths required");
        SparkSession spark = SparkSession.builder().appName("Step8DVerifyPredictions")
                .master("local[2]").config("spark.driver.memory", "2g")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
                .config("spark.ui.enabled", "false").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        try {
            Dataset<Row> referenceKeys = null;
            for (String path : args) {
            Dataset<Row> df = spark.read().parquet(path);
            Dataset<Row> keysDf = df.select("PULocationID", "civil_hour_id");
            if (referenceKeys == null) referenceKeys = keysDf;
            else if (referenceKeys.exceptAll(keysDf).count() != 0 || keysDf.exceptAll(referenceKeys).count() != 0)
                throw new IllegalStateException("Validation keys differ: " + path);
            Dataset<Row> diff = df.withColumn("err", col("prediction").minus(col("label")));
            Row r = diff.agg(count(lit(1)).alias("n"),
                    countDistinct(struct(col("PULocationID"), col("civil_hour_id"))).alias("keys"),
                    avg(abs(col("err"))).alias("mae"),
                    sqrt(avg(pow(col("err"), 2))).alias("rmse"),
                    avg(col("err")).alias("bias"),
                    sum(pow(col("err"), 2)).alias("sse"),
                    sum(col("label")).alias("sumy"),
                    sum(pow(col("label"), 2)).alias("sumy2"),
                    min(col("pickup_hour")).alias("first"),
                    max(col("pickup_hour")).alias("last")).first();
            long n = ((Number)r.getAs("n")).longValue();
            long keys = ((Number)r.getAs("keys")).longValue();
            double sy = ((Number)r.getAs("sumy")).doubleValue();
            double sst = ((Number)r.getAs("sumy2")).doubleValue() - sy * sy / n;
            double r2 = 1.0 - ((Number)r.getAs("sse")).doubleValue() / sst;
            if (n != 75744 || keys != n || !String.valueOf((Object)r.getAs("first")).startsWith("2026-07-08") ||
                    !String.valueOf((Object)r.getAs("last")).startsWith("2026-07-19"))
                throw new IllegalStateException("Validation range/key/count mismatch: " + r);
            System.out.printf("METRICS path=%s n=%d mae=%.12f rmse=%.12f r2=%.12f bias=%.12f first=%s last=%s%n",
                    path, n, ((Number)r.getAs("mae")).doubleValue(), ((Number)r.getAs("rmse")).doubleValue(), r2,
                    ((Number)r.getAs("bias")).doubleValue(), r.getAs("first"), r.getAs("last"));
            }
        } finally {
            spark.stop();
        }
    }
}
