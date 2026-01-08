package com.project;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.avro.AvroWriters;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.Serializable;

public class NegativeTweetAlertJob {

    public static void main(String[] args) throws Exception {
        // 1. Flink Çalışma Ortamını Hazırla
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // KRİTİK AYAR: HDFS'e dosya yazabilmek (dosyayı kapatıp kaydetmek) için Checkpoint şarttır.
        // Her 10.000 ms (10 saniye) de bir durumu kaydeder.
        env.enableCheckpointing(10000);

        // 2. Kafka Kaynağı (Source) Ayarları
        KafkaSource<String> source = KafkaSource.<String>builder()
                // DİKKAT: Docker içinden Kafka'ya ulaşmak için "kafka:29092" kullanıyoruz.
                .setBootstrapServers("kafka:29092")
                .setTopics("tweets_topic")
                .setGroupId("flink-avro-group")
                .setStartingOffsets(OffsetsInitializer.earliest()) // En baştan başla
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Akışı Başlat
        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // JSON Parse işlemi için Jackson Mapper
        ObjectMapper mapper = new ObjectMapper();

        // 3. String (JSON) veriyi Tweet Nesnesine (POJO) Çevir
        DataStream<Tweet> tweetStream = stream.map(jsonString -> {
            try {
                // Gelen string'i Tweet nesnesine çevir
                return mapper.readValue(jsonString, Tweet.class);
            } catch (Exception e) {
                // Eğer JSON bozuksa null dön (sistemi çökertme)
                System.err.println("JSON Parse Hatası: " + jsonString);
                return null;
            }
        }).filter(tweet -> tweet != null); // Null olanları (hatalıları) akıştan çıkar

        // --- GÖREV A: ALERT (Sadece Negatifleri Ekrana Bas) ---
        tweetStream
            .filter(t -> "negative".equals(t.airline_sentiment))
            .map(t -> "⚠️ ALERT [" + t.airline + "]: " + t.text)
            .print(); // TaskManager loglarına yazar

        // --- GÖREV B: HDFS'e AVRO FORMATINDA YAZMA ---
        
        // Avro için FileSink Tanımla
        FileSink<Tweet> avroSink = FileSink
                .forBulkFormat(new Path("hdfs://namenode:9000/project/streamed_tweets_avro"), AvroWriters.forReflectRecord(Tweet.class))
                .build();

        // Akışı Sink'e bağla
        tweetStream.sinkTo(avroSink);

        // Job'ı Başlat
        env.execute("Twitter Stream Avro & Alert Job");
    }

    // Veri Modeli (POJO) - Avro şeması ve JSON parse için gereklidir
    // DİKKAT: Tüm alanlar public olmalı ve boş constructor bulunmalıdır.
    public static class Tweet implements Serializable {
        public String tweet_id;
        public String airline_sentiment;
        public String airline;
        public String text;
        public int retweet_count;
        public String tweet_created; // CSV'den gelen tarih alanı
        
        // Boş Constructor (Zorunlu)
        public Tweet() {} 

        @Override
        public String toString() {
            return "Tweet{id='" + tweet_id + "', airline='" + airline + "'}";
        }
    }
}