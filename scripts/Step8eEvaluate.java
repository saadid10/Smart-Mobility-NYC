import java.nio.file.*;
import java.io.*;
import java.util.*;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;

/** Read-only Spark MLlib inference from frozen models; no fit or model selection. */
public class Step8eEvaluate {
    static final String[] NAMES = {"april_LR","april_RF","april_GBT","jan_apr_LR","jan_apr_RF","jan_apr_GBT"};
    static Dataset<Row> split(Dataset<Row> source, String name, String part) {
        var hour=col("pickup_hour"); var month=col("month");
        if (part.equals("train")) {
            var april=month.equalTo(4).and(hour.geq(lit("2026-04-08 00:00:00"))).and(hour.lt(lit("2026-05-01 00:00:00")));
            var jan=month.equalTo(1).and(hour.geq(lit("2026-01-08 00:00:00"))).and(hour.lt(lit("2026-02-01 00:00:00")));
            return source.where(col("year").equalTo(2026).and(name.startsWith("april_")?april:april.or(jan)));
        }
        var lower=part.equals("validation")?"2026-07-08 00:00:00":"2026-07-20 00:00:00";
        var upper=part.equals("validation")?"2026-07-20 00:00:00":"2026-08-01 00:00:00";
        return source.where(col("year").equalTo(2026).and(month.equalTo(7))
                .and(hour.geq(lit(lower))).and(hour.lt(lit(upper))));
    }
    static String metrics(Dataset<Row> frame, String field) {
        var e=col(field).minus(col("label"));
        Row r=frame.agg(count(lit(1)).alias("n"),avg(abs(e)).alias("mae"),sqrt(avg(pow(e,2))).alias("rmse"),
                avg(e).alias("bias"),sum(pow(e,2)).alias("sse"),sum(col("label")).alias("sy"),
                sum(pow(col("label"),2)).alias("sy2")).first();
        long n=((Number)r.getAs("n")).longValue();
        double sy=((Number)r.getAs("sy")).doubleValue();
        double sst=((Number)r.getAs("sy2")).doubleValue()-sy*sy/n;
        return String.format(Locale.ROOT,"%d\t%.12f\t%.12f\t%.12f\t%.12f",n,
                ((Number)r.getAs("mae")).doubleValue(),((Number)r.getAs("rmse")).doubleValue(),
                1-((Number)r.getAs("sse")).doubleValue()/sst,((Number)r.getAs("bias")).doubleValue());
    }
    public static void main(String[] args) throws Exception {
        if (args.length!=3) throw new IllegalArgumentException("features, model root, output root required");
        Path out=Paths.get(args[2]); Files.createDirectories(out);
        Path table=out.resolve("evaluation_results.tsv");
        if (Files.exists(table)) throw new IllegalStateException("Results already exist: " + table);
        SparkSession spark=SparkSession.builder().appName("Step8E_FrozenEvaluation").master("local[2]")
                .config("spark.driver.memory","2g").config("spark.sql.shuffle.partitions","4")
                .config("spark.sql.session.timeZone","UTC").config("spark.sql.timestampType","TIMESTAMP_NTZ")
                .config("spark.ui.enabled","false").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        try (PrintWriter writer=new PrintWriter(Files.newBufferedWriter(table))) {
            writer.println("name\tsplit\tn\tmae\trmse\tr2\tbias\tclipped_n\tclipped_mae\tclipped_rmse\tclipped_r2\tclipped_bias\tnegative_count\tseconds_inference_write");
            Dataset<Row> source=spark.read().parquet(args[0]);
            for (String name:NAMES) {
                PipelineModel model=PipelineModel.load(Paths.get(args[1],name,"PipelineModel").toString());
                if(model.stages().length!=5) throw new IllegalStateException("Pipeline stages != 5: "+name);
                for(String part:new String[]{"train","validation","test"}) {
                    int expected=part.equals("train")?(name.startsWith("april_")?145176:296664):75744;
                    Path dest=out.resolve(Paths.get("predictions",name,part));
                    if(Files.exists(dest)) throw new IllegalStateException("Destination exists: "+dest);
                    Files.createDirectories(dest.getParent());
                    long t=System.nanoTime();
                    Dataset<Row> pred=model.transform(split(source,name,part)).select("PULocationID","Borough","service_zone",
                            "pickup_hour","pickup_date","civil_hour_id","hour","day_of_week","is_weekend","label","prediction")
                            .withColumn("prediction_clipped",greatest(lit(0.0),col("prediction")));
                    pred.coalesce(2).write().mode("errorifexists").parquet(dest.toString());
                    double seconds=(System.nanoTime()-t)/1e9;
                    Dataset<Row> saved=spark.read().parquet(dest.toString());
                    Row check=saved.agg(count(lit(1)).alias("n"),countDistinct(struct(col("PULocationID"),col("civil_hour_id"))).alias("keys"),
                            sum(when(col("prediction").lt(0),1).otherwise(0)).alias("negative")).first();
                    if (((Number)check.getAs("n")).intValue()!=expected || ((Number)check.getAs("keys")).intValue()!=expected)
                        throw new IllegalStateException("Counts/keys: "+name+" "+part);
                    String raw=metrics(saved,"prediction"), clipped=metrics(saved,"prediction_clipped");
                    String line=name+"\t"+part+"\t"+raw+"\t"+clipped+"\t"+check.getAs("negative")+"\t"+String.format(Locale.ROOT,"%.2f",seconds);
                    writer.println(line); writer.flush(); System.out.println("RESULT "+line);
                }
                model=null; spark.catalog().clearCache();
            }
            for(String part:new String[]{"validation","test"}) {
                Dataset<Row> subset=split(source,"jan_apr_LR",part);
                for(String name:new String[]{"lag24","lag168"}) {
                    String field=name.equals("lag24")?"lag_24h":"lag_168h";
                    Dataset<Row> b=subset.select(col("label"),col(field).alias("prediction"))
                            .withColumn("prediction_clipped",greatest(lit(0.0),col("prediction")));
                    String line=name+"\t"+part+"\t"+metrics(b,"prediction")+"\t"+metrics(b,"prediction_clipped")+"\t0\t0";
                    writer.println(line); writer.flush(); System.out.println("RESULT "+line);
                }
            }
        } finally {spark.stop();}
    }
}
