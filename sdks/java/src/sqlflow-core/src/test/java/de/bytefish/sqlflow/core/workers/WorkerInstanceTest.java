package de.bytefish.sqlflow.core.workers;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkerInstanceTest {

    /**
     * A dispatcher that simply blocks until its thread is interrupted,
     * simulating a running worker loop.
     */
    private static final class BlockingDispatcher implements SqlFlowDispatcher {
        @Override
        public void runWorker(WorkerOptions options) {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static WorkerOptions options() {
        return WorkerOptions.builder()
                .tenantId("tenant")
                .workerId("w1")
                .queue("queue")
                .claimTimeout(30)
                .batchSize(1)
                .concurrency(1)
                .build();
    }

    @Test
    void startTwiceThrowsIllegalStateException() throws Exception {
        WorkerInstance worker = new WorkerInstance(options(), new BlockingDispatcher());

        worker.start();
        try {
            assertThrows(IllegalStateException.class, worker::start);
            assertTrue(worker.isRunning());
        } finally {
            worker.close();
        }

        assertFalse(worker.isRunning());
    }

    @Test
    void stopWithoutStartIsNoOp() {
        WorkerInstance worker = new WorkerInstance(options(), new BlockingDispatcher());
        assertDoesNotThrow(worker::stop);
        assertFalse(worker.isRunning());
    }

    @Test
    void closeInterruptsAndJoinsWorkerThread() throws Exception {
        WorkerInstance worker = new WorkerInstance(options(), new BlockingDispatcher());

        worker.start();
        assertTrue(worker.isRunning());

        worker.close();

        assertFalse(worker.isRunning());
    }
}
