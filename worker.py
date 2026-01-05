"""
Temporal Worker for GM Batch Processing POC.

The worker is responsible for:
- Connecting to Temporal server
- Registering workflows and activities
- Polling the task queue for work
- Executing workflows and activities

Run this worker to process batch jobs triggered by the BFF.
"""
import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from workflows import BatchProcessorWorkflow, VINProcessorWorkflow
from activities import (
    get_next_batch_from_bff,
    check_consent,
    publish_to_eventhub,
    wait_for_eventhub_response,
    update_bff_status,
)


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    """
    Start the Temporal worker.

    In production, you would:
    - Configure connection to Temporal Cloud or self-hosted cluster
    - Set up TLS/mTLS for secure communication
    - Configure appropriate worker tuning parameters
    - Run multiple workers for high availability
    """
    # Connect to Temporal server
    # For production, update with your Temporal Cloud endpoint or self-hosted address
    client = await Client.connect(
        "localhost:7233",
        # For Temporal Cloud, use:
        # namespace="your-namespace.account-id",
        # tls=TLSConfig(...),
    )

    logger.info("Connected to Temporal server")

    # Create worker instance
    # Workers poll the task queue and execute workflows/activities
    worker = Worker(
        client,
        task_queue="gm-batch-processing-queue",
        workflows=[
            BatchProcessorWorkflow,
            VINProcessorWorkflow,
        ],
        activities=[
            get_next_batch_from_bff,
            check_consent,
            publish_to_eventhub,
            wait_for_eventhub_response,
            update_bff_status,
        ],
        # WORKER TUNING: Adjust these parameters based on your workload
        #
        # max_concurrent_activities: Maximum number of activities to run concurrently
        # - Default: 100
        # - Increase for I/O-bound activities (REST calls, EventHub)
        # - Example: max_concurrent_activities=200
        #
        # max_concurrent_workflow_tasks: Maximum concurrent workflow tasks
        # - Default: 100
        # - Usually doesn't need adjustment
        #
        # max_concurrent_activity_task_pollers: Number of pollers for activities
        # - Default: 5
        # - Increase if you have high activity throughput
        #
        # Example configuration for production:
        # max_concurrent_activities=500,  # Handle many concurrent REST calls
        # max_cached_workflows=1000,      # Cache more workflow instances
    )

    logger.info("Starting worker on task queue: gm-batch-processing-queue")
    logger.info("Worker will execute BatchProcessorWorkflow and VINProcessorWorkflow")
    logger.info("Press Ctrl+C to stop the worker")

    # Run the worker
    # This will block until interrupted (Ctrl+C)
    try:
        await worker.run()
    except asyncio.CancelledError:
        logger.info("Worker shutdown requested")
    finally:
        logger.info("Worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
