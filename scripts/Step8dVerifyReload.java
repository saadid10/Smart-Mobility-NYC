import org.apache.spark.ml.PipelineModel;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

/** Read-only Windows reload and one validation inference; no fitting or test access. */
public class Step8dVerifyReload {
    public static void main(String[] args) {
        if (args.length != 2) throw new IllegalArgumentException("model path and feature path required");
        SparkSession spark = SparkSession.builder().appName("Step8DVerifyReload")
                .master("local[2]").config("spark.driver.memory", "2g")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
                .config("spark.ui.enabled", "false").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        try {
            PipelineModel model = PipelineModel.load(args[0]);
            Dataset<Row> one = spark.read().parquet(args[1])
                    .where(col("year").equalTo(2026).and(col("month").equalTo(7))
                            .and(col("pickup_hour").equalTo(lit("2026-07-08 00:00:00"))))
                    .limit(1);
            Row result = model.transform(one).select("prediction").first();
            if (result == null || !Double.isFinite(((Number)result.get(0)).doubleValue()))
                throw new IllegalStateException("Inference failed");
            System.out.printf("WINDOWS_RELOAD_OK spark=%s stages=%d prediction=%.8f%n",
                    spark.version(), model.stages().length, ((Number)result.get(0)).doubleValue());
        } finally { spark.stop(); }
    }
}
