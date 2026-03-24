package com.example.flink;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class MetadataStressJob {
    public static void main(String[] args) throws Exception {
        // Initialize the Flink execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Create a simple continuous source so the job runs long enough to observe JobManager stress
        DataStream<Long> stream = env.fromSequence(1, Long.MAX_VALUE);

        // To avoid StackOverflowError during Flink's JobGraph translation,
        // we must avoid a single linear dependency chain of depth 3000.
        // Instead, we fan out the stream into 100 independent parallel branches, 
        // each exactly 30 operators deep.
        // 100 branches * 30 maps = 3000 distinct map vertices.
        for (int branch = 1; branch <= 100; branch++) {
            DataStream<Long> branchStream = stream.map(new NoOpMapper())
                                                  .name("FanOut-B" + branch)
                                                  .slotSharingGroup("ss-fanout-" + branch)
                                                  .returns(Types.LONG);
            for (int depth = 1; depth < 30; depth++) {
                branchStream = branchStream.map(new NoOpMapper())
                                           .name("NoOpMap-B" + branch + "-D" + depth)
                                           .slotSharingGroup("ss-" + branch + "-" + depth)
                                           .returns(Types.LONG);
            }
            // Add a sink to finish each branch (inherits the last slotSharingGroup)
            branchStream.print().name("PrintSink-B" + branch);
        }

        // Execute the Flink job
        env.execute("Metadata Stress Job - 150 Chained Maps");
    }

    /**
     * A simple no-op MapFunction.
     * The goal is just to create operator metadata for the JobManager without taking up TaskManager resources.
     */
    public static class NoOpMapper implements MapFunction<Long, Long> {
        @Override
        public Long map(Long value) throws Exception {
            // Keep the map operation extremely lightweight (no-op)
            return value;
        }
    }
}
