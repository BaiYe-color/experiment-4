import java.io.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import scala.Tuple2;

public class Mining {
    // Each nonempty line is a transaction; duplicate items count only once.
    static List<String> subsets(String line) {
        TreeSet<String> set = new TreeSet<>();
        for (String x : line.trim().split(",")) {
            x=x.trim();
            if (!x.matches("[A-Za-z0-9_]+"))
                throw new IllegalArgumentException("Invalid item: " + x);
            set.add(x);
        }
        if(set.size()>20) throw new IllegalArgumentException("Transaction too wide");
        List<String> items=new ArrayList<>(set), result=new ArrayList<>();
        for(int mask=1;mask<(1<<items.size());mask++) {
            List<String> subset=new ArrayList<>();
            for(int j=0;j<items.size();j++) if((mask&(1<<j))!=0) subset.add(items.get(j));
            result.add(String.join(",",subset));
        }
        return result;
    }
    static String format(String key,long count) {return key+"\t"+count;}
    public static void main(String[] args)throws Exception {
        if(args.length!=4) throw new IllegalArgumentException("serial|spark input output minCount");
        long min=Long.parseLong(args[3]);
        if(min<1)throw new IllegalArgumentException("minCount must be positive");
        long start=System.nanoTime();
        if(args[0].equals("serial")) {
            Map<String,Long> counts=new TreeMap<>();long n=0;
            try(BufferedReader in=Files.newBufferedReader(Paths.get(args[1]),StandardCharsets.UTF_8)) {
                String line;
                while((line=in.readLine())!=null) {
                    if(line.trim().isEmpty())continue;n++;
                    for(String s:subsets(line))counts.merge(s,1L,Long::sum);
                }
            }
            List<String> out=new ArrayList<>();
            for(var e:counts.entrySet())if(e.getValue()>=min)out.add(format(e.getKey(),e.getValue()));
            Files.write(Paths.get(args[2]),out,StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW);
            System.out.println("MODE=serial TRANSACTIONS="+n+" FREQUENT="+out.size());
        } else if(args[0].equals("spark")) {
            try(JavaSparkContext sc=new JavaSparkContext(new SparkConf().setAppName("Lab4 Frequent Itemsets"))) {
                sc.setLogLevel("WARN");
                JavaRDD<String> transactions=sc.textFile(args[1],4).filter(x->!x.trim().isEmpty()).cache();
                long n=transactions.count();
                System.out.println("MASTER="+sc.master()+" PARTITIONS="+transactions.getNumPartitions());
                JavaPairRDD<String,Long> counts=transactions.flatMapToPair(line->{
                    List<Tuple2<String,Long>> rows=new ArrayList<>();
                    for(String s:subsets(line))rows.add(new Tuple2<>(s,1L));
                    return rows.iterator();
                }).reduceByKey((a,b)->a+b,4);
                JavaPairRDD<String,Long> frequent=counts.filter(e->e._2()>=min).cache();
                long k=frequent.count();
                frequent.sortByKey(true,1).map(e->format(e._1(),e._2())).saveAsTextFile(args[2]);
                System.out.println("MODE=spark TRANSACTIONS="+n+" FREQUENT="+k);
            }
        } else throw new IllegalArgumentException("Unknown mode");
        System.out.printf(Locale.ROOT,"ELAPSED_SECONDS=%.3f%n",(System.nanoTime()-start)/1e9);
    }
}
