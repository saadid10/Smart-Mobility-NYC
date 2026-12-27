import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;
import java.nio.file.*;

/** Read-only selected-model test diagnostics, no model fit. */
public class Step8eSegments {
    static void save(Dataset<Row> frame, String output, String group) {
        var err=col("prediction").minus(col("label"));
        Dataset<Row> result=frame.groupBy(col(group)).agg(count(lit(1)).alias("n"),
                avg(abs(err)).alias("mae"),sqrt(avg(pow(err,2))).alias("rmse"),
                avg(err).alias("bias"),sum(when(err.lt(0),1).otherwise(0)).alias("under_count"),
                sum(when(col("prediction").lt(0),1).otherwise(0)).alias("negative_count"));
        result.coalesce(1).write().mode("errorifexists").option("header","true").csv(output);
    }
    public static void main(String[] args) {
        if(args.length!=2) throw new IllegalArgumentException("selected test Parquet and output directory required");
        SparkSession spark=SparkSession.builder().appName("Step8E_Segments").master("local[2]")
                .config("spark.driver.memory","2g").config("spark.sql.shuffle.partitions","4")
                .config("spark.sql.session.timeZone","UTC").config("spark.sql.timestampType","TIMESTAMP_NTZ")
                .config("spark.ui.enabled","false").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        try {
            Dataset<Row> base=spark.read().parquet(args[0]);
            Dataset<Row> df=base.withColumn("zone_id",col("PULocationID"))
                    .withColumn("time_hour",col("hour"))
                    .withColumn("iso_day",col("day_of_week"))
                    .withColumn("day_type",when(col("is_weekend"),"weekend").otherwise("weekday"))
                    .withColumn("peak_type",when(col("hour").between(7,9).or(col("hour").between(16,19)),"peak").otherwise("off_peak"))
                    .withColumn("demand_band",when(col("label").equalTo(0),"zero")
                            .when(col("label").lt(100),"1_99").when(col("label").lt(250),"100_249").otherwise("250_plus"))
                    .withColumn("zero_demand",when(col("label").equalTo(0),"zero").otherwise("positive"));
            for(String group:new String[]{"Borough","zone_id","time_hour","iso_day","day_type","peak_type","demand_band","zero_demand"})
                save(df,Paths.get(args[1],group).toString(),group);
            Dataset<Row> evolution=df.groupBy("pickup_hour").agg(sum("label").alias("actual"),
                    sum("prediction").alias("predicted_raw"),sum("prediction_clipped").alias("predicted_clipped"));
            evolution.coalesce(1).write().mode("errorifexists").option("header","true").csv(Paths.get(args[1],"timeline").toString());
            Dataset<Row> histogram=df.withColumn("residual_bin",floor(col("prediction").minus(col("label")).divide(5)).multiply(5))
                    .groupBy("residual_bin").agg(count(lit(1)).alias("n"));
            histogram.coalesce(1).write().mode("errorifexists").option("header","true").csv(Paths.get(args[1],"residual_histogram").toString());
            Dataset<Row> scatter=df.where(pmod(xxhash64(col("PULocationID"),col("civil_hour_id")),lit(100)).lt(2))
                    .select("PULocationID","civil_hour_id","label","prediction","prediction_clipped");
            scatter.coalesce(1).write().mode("errorifexists").option("header","true").csv(Paths.get(args[1],"scatter_sample").toString());
            System.out.println("SEGMENTS_COMPLETE");
        } finally {spark.stop();}
    }
}
