"""
Workflow Starter for GM Batch Processing POC.

This demonstrates how the BFF would trigger the batch processing workflow
when a new batch is uploaded or ready for processing.

"""
import asyncio
import uuid
from datetime import timedelta

from temporalio.client import Client

from workflows import BatchProcessorWorkflow


async def trigger_batch_processing(batch_id: str = None):
    """
    Trigger batch processing workflow.

    This function would be called by your BFF when:
    1. A new file is uploaded via UI
    2. A REST endpoint receives a batch submission
    3. A nightly feeder job completes

    In production, this would be integrated into your BFF as a function
    that gets called after validating and storing the batch data.

    Args:
        batch_id: Unique identifier for the batch. If None, generates a new UUID.
    """
    # Generate batch ID if not provided
    if batch_id is None:
        batch_id = f"batch-{uuid.uuid4()}"

    print(f"\n{'='*60}")
    print(f"Triggering batch processing for batch_id: {batch_id}")
    print(f"{'='*60}\n")

    # Connect to Temporal server
    client = await Client.connect("localhost:7233")

    # Start the workflow
    # This is the event-driven trigger - BFF calls this when batch is ready
    handle = await client.start_workflow(
        BatchProcessorWorkflow.run,
        args=[batch_id],
        id=f"batch-processor-{batch_id}",  # Unique workflow ID
        task_queue="gm-batch-processing-queue",
        # Workflow execution timeout (max time for entire batch)
        # Adjust based on expected batch size
        execution_timeout=timedelta(hours=2),
    )

    print(f"✓ Workflow started successfully!")
    print(f"  Workflow ID: {handle.id}")
    print(f"  Run ID: {handle.result_run_id}")
    print(f"\nThe workflow will now:")
    print("  1. Fetch batches of VINs from BFF every 5 seconds")
    print("  2. Create child workflows for each VIN")
    print("  3. Process each VIN through the 3-step flow")
    print("  4. Continue until no more VINs are available")
    print(f"\n{'='*60}\n")

    return handle


async def trigger_batch_with_signal():
    """
    Advanced: Trigger workflow using signal-with-start pattern.

    This pattern is useful when you want to:
    - Ensure only one workflow instance runs per batch
    - Add new VINs to an already running workflow
    - Restart processing if workflow completed

    Signal-with-start will:
    - Start the workflow if it doesn't exist
    - Signal the existing workflow if it's already running
    """
    batch_id = f"batch-{uuid.uuid4()}"

    print(f"\n{'='*60}")
    print(f"Using signal-with-start pattern for batch_id: {batch_id}")
    print(f"{'='*60}\n")

    client = await Client.connect("localhost:7233")

    # This will start the workflow if not running, or signal if already running
    # Useful for handling concurrent file uploads to the same batch
    handle = await client.start_workflow(
        BatchProcessorWorkflow.run,
        args=[batch_id],
        id=f"batch-processor-{batch_id}",
        task_queue="gm-batch-processing-queue",
    )

    print(f"✓ Workflow started/signaled successfully!")
    print(f"  Workflow ID: {handle.id}")

    return handle


async def check_workflow_status(workflow_id: str):
    """
    Check the status of a running workflow.

    This could be used by the BFF to:
    - Show progress in the UI dashboard
    - Check if processing is complete
    - Handle errors or failures

    Args:
        workflow_id: The workflow ID (e.g., "batch-processor-batch-123")
    """
    client = await Client.connect("localhost:7233")

    # Get workflow handle
    handle = client.get_workflow_handle(workflow_id)

    # Check if workflow is running
    try:
        description = await handle.describe()

        print(f"\nWorkflow Status for {workflow_id}:")
        print(f"  Status: {description.status}")
        print(f"  Start Time: {description.start_time}")
        print(f"  Execution Time: {description.execution_time}")

        # If workflow is complete, get the result
        if description.status.name == "COMPLETED":
            result = await handle.result()
            print(f"\nWorkflow Result:")
            print(f"  Batch ID: {result.batch_id}")
            print(f"  Total VINs Processed: {result.total_vins_processed}")
            print(f"  Successful: {result.successful}")
            print(f"  Failed: {result.failed}")
            print(f"  Duration: {result.duration_seconds:.2f} seconds")

    except Exception as e:
        print(f"Error checking workflow status: {e}")


async def main():
    """
    Example usage demonstrating how BFF would trigger batch processing.
    """
    print("\n" + "="*60)
    print("GM Batch Processing POC - Workflow Starter")
    print("="*60)

    # Example 1: Simple workflow trigger (typical use case)
    print("\nExample 1: Triggering batch processing (normal flow)")
    handle = await trigger_batch_processing()

    # Wait a bit for workflow to start processing
    print("\nWaiting 3 seconds for workflow to start...")
    await asyncio.sleep(3)

    # Example 2: Check workflow status
    print("\nExample 2: Checking workflow status")
    await check_workflow_status(handle.id)

    # Example 3: Demonstrate signal-with-start (advanced pattern)
    print("\n\nExample 3: Using signal-with-start pattern")
    print("(This ensures idempotent workflow starts)")
    await trigger_batch_with_signal()

    print("\n" + "="*60)
    print("Examples complete!")
    print("\nTo view workflow execution:")
    print("  1. Open Temporal Web UI at http://localhost:8233")
    print("  2. Find your workflow by ID")
    print("  3. View execution history, child workflows, and activity results")
    print("="*60 + "\n")


if __name__ == "__main__":
    asyncio.run(main())
