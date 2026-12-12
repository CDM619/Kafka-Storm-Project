package com.demo;

import org.apache.storm.Config;
import org.apache.storm.StormSubmitter;
import org.apache.storm.kafka.spout.FirstPollOffsetStrategy;
import org.apache.storm.kafka.spout.KafkaSpout;
import org.apache.storm.kafka.spout.KafkaSpoutConfig;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;

import java.util.HashMap;
import java.util.Map;

public class KafkaStormTopology {

    // -------------------------
    // Split Bolt
    // -------------------------
    public static class SplitBolt extends BaseRichBolt {

        private OutputCollector collector;

        @Override
        public void prepare(Map<String, Object> conf,
                            TopologyContext context,
                            OutputCollector collector) {
            this.collector = collector;
        }

        @Override
        public void execute(Tuple tuple) {

            String sentence = tuple.getStringByField("value");

            if (sentence != null) {

                String[] words = sentence.toLowerCase().split("\\s+");

                for (String word : words) {

                    if (!word.isEmpty()) {
                        collector.emit(new Values(word));
                    }

                }

            }

            collector.ack(tuple);

        }

        @Override
        public void declareOutputFields(OutputFieldsDeclarer declarer) {
            declarer.declare(new Fields("word"));
        }
    }

    // -------------------------
    // Count Bolt
    // -------------------------
    public static class CountBolt extends BaseRichBolt {

        private final Map<String, Integer> counts = new HashMap<>();
        private OutputCollector collector;

        @Override
        public void prepare(Map<String, Object> conf,
                            TopologyContext context,
                            OutputCollector collector) {
            this.collector = collector;
        }

        @Override
        public void execute(Tuple tuple) {

            String word = tuple.getStringByField("word");

            int count = counts.getOrDefault(word, 0) + 1;

            counts.put(word, count);

            System.out.println("WORD COUNT -> " + word + " : " + count);

            collector.ack(tuple);

        }

        @Override
        public void declareOutputFields(OutputFieldsDeclarer declarer) {
        }
    }

    // -------------------------
    // Main Topology
    // -------------------------
    public static void main(String[] args) throws Exception {

        KafkaSpoutConfig<String, String> spoutConfig =
                KafkaSpoutConfig.builder("kafka:29092", "first-topic")
                        .setProp("group.id", "storm-group")
                        .setFirstPollOffsetStrategy(
                                FirstPollOffsetStrategy.EARLIEST)
                        .build();

        TopologyBuilder builder = new TopologyBuilder();

        builder.setSpout(
                "kafka-spout",
                new KafkaSpout<>(spoutConfig),
                1);

        builder.setBolt(
                "split",
                new SplitBolt(),
                1)
                .shuffleGrouping("kafka-spout");

        builder.setBolt(
                "count",
                new CountBolt(),
                1)
                .fieldsGrouping("split", new Fields("word"));

        Config config = new Config();

        StormSubmitter.submitTopology(
                "kafka-word-count",
                config,
                builder.createTopology());

    }
}
