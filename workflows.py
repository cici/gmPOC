"""
Temporal Workflows for GM Batch Processing POC.

This demonstrates the recommended architecture:
- BatchProcessorWorkflow: Parent workflow triggered by BFF when batch is ready
- VINProcessorWorkflow: Child workflow for each individual VIN (3-step flow)
"""
import asyncio
import uuid
from datetime import timedelta
from typing import List

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from shared import (
        VINData,
        VINProcessingResult,
        BatchProcessingResult,
        ProcessingStatus,
    )
    from activities import (
        get_next_batch_from_bff,
        check_consent,
        publish_to_eventhub,
        wait_for_eventhub_response,
        update_bff_status,
    )


@workflow.defn
class VINProcessorWorkflow:
    """
    Child workflow that processes a single VIN through the 3-step flow:
    1. Check consent
    2. Publish to EventHub topic
    3. Wait for response from domain
    4. Update BFF with final status

    Each VIN gets its own workflow instance for independent processing and tracking.
    """

    @workflow.run
    async def run(self, vin_data: VINData) -> VINProcessingResult:
        """
        Process a single VIN through the complete flow.

        Args:
            vin_data: VIN and command information

        Returns:
            VINProcessingResult with final status
        """
        workflow.logger.info(f"Starting VIN processing workflow for {vin_data.vin}")

        try:
            # STEP 1: Check consent
            # ERROR HANDLING: Add retry policy here for transient failures
            # Example: retry_policy=RetryPolicy(
            #     initial_interval=timedelta(seconds=1),
            #     maximum_interval=timedelta(seconds=10),
            #     maximum_attempts=3,
            #     backoff_coefficient=2.0
            # )
            consent_result = await workflow.execute_activity(
                check_consent,
                args=[vin_data.vin],
                start_to_close_timeout=timedelta(seconds=30),
            )

            if not consent_result.has_consent:
                workflow.logger.warning(f"No consent for VIN {vin_data.vin}: {consent_result.reason}")

                # Update BFF with no-consent status
                await workflow.execute_activity(
                    update_bff_status,
                    args=[vin_data.vin, ProcessingStatus.NO_CONSENT, {"reason": consent_result.reason}],
                    start_to_close_timeout=timedelta(seconds=30),
                )

                return VINProcessingResult(
                    vin=vin_data.vin,
                    status=ProcessingStatus.NO_CONSENT,
                    message=consent_result.reason
                )

            workflow.logger.info(f"Consent verified for VIN {vin_data.vin}")

            # STEP 2: Publish CAF message to EventHub topic
            # RATE LIMITING: The parent workflow controls when child workflows start
            # to achieve the desired throughput (e.g., 600 VINs/min for vehicle commands)
            publish_result = await workflow.execute_activity(
                publish_to_eventhub,
                args=[vin_data.vin, vin_data.command, vin_data.command_type],
                start_to_close_timeout=timedelta(seconds=30),
            )

            if not publish_result.success:
                raise Exception(f"Failed to publish message to EventHub for VIN {vin_data.vin}")

            workflow.logger.info(
                f"Published message {publish_result.message_id} to topic {publish_result.topic}"
            )

            # STEP 3: Wait for response from domain via EventHub
            # This is a long-running activity that polls EventHub for the response
            # ERROR HANDLING: Use heartbeat_timeout to detect stuck activities
            domain_response = await workflow.execute_activity(
                wait_for_eventhub_response,
                args=[vin_data.vin, publish_result.message_id],
                start_to_close_timeout=timedelta(minutes=5),  # Max time to wait for response
                heartbeat_timeout=timedelta(seconds=30),  # Detect if activity stops heartbeating
            )

            workflow.logger.info(
                f"Received domain response for VIN {vin_data.vin}: {domain_response.status}"
            )

            # STEP 4: Update BFF with final status
            await workflow.execute_activity(
                update_bff_status,
                args=[vin_data.vin, domain_response.status, domain_response.details],
                start_to_close_timeout=timedelta(seconds=30),
            )

            workflow.logger.info(f"Successfully processed VIN {vin_data.vin}")

            return VINProcessingResult(
                vin=vin_data.vin,
                status=domain_response.status,
                message="Processing completed successfully",
                details=domain_response.details
            )

        except Exception as e:
            workflow.logger.error(f"Error processing VIN {vin_data.vin}: {str(e)}")

            # Update BFF with failure status
            await workflow.execute_activity(
                update_bff_status,
                args=[vin_data.vin, ProcessingStatus.FAILED, {"error": str(e)}],
                start_to_close_timeout=timedelta(seconds=30),
            )

            return VINProcessingResult(
                vin=vin_data.vin,
                status=ProcessingStatus.FAILED,
                message=str(e)
            )


@workflow.defn
class BatchProcessorWorkflow:
    """
    Parent workflow that orchestrates batch processing.

    This workflow is triggered by BFF when a new batch is ready (event-driven).
    It continuously fetches batches of VINs (up to 50 at a time) every 5 seconds
    and spawns child workflows for each VIN until no more VINs are available.

    Key features:
    - Event-driven trigger (not polling) 
    - Fetches VINs in batches to control throughput
    - Creates child workflow for each VIN for independent processing
    - Continues until BFF returns empty batch
    """

    @workflow.run
    async def run(self, batch_id: str) -> BatchProcessingResult:
        """
        Process all VINs in the batch.

        Args:
            batch_id: Identifier for the batch (from BFF)

        Returns:
            BatchProcessingResult with summary statistics
        """
        workflow.logger.info(f"Starting batch processing workflow for batch_id: {batch_id}")

        start_time = workflow.now()
        total_vins_processed = 0
        successful = 0
        failed = 0

        # Continuously fetch and process VINs until none remain
        while True:
            # Fetch next batch of VINs from BFF (up to 50)
            workflow.logger.info(f"Fetching next batch of VINs for batch_id: {batch_id}")

            vins = await workflow.execute_activity(
                get_next_batch_from_bff,
                args=[batch_id, 50],  # Fetch up to 50 VINs
                start_to_close_timeout=timedelta(seconds=30),
            )

            # If no VINs returned, we're done processing
            if not vins:
                workflow.logger.info(f"No more VINs available for batch_id: {batch_id}")
                break

            workflow.logger.info(f"Retrieved {len(vins)} VINs from BFF")

            # Create child workflow for each VIN
            # These run independently and can be tracked/queried separately
            child_handles = []
            for vin_data in vins:
                # Each child workflow gets a unique ID for tracking
                # Use workflow.uuid4() for deterministic UUID generation
                unique_id = workflow.uuid4()
                child_id = f"vin-{vin_data.vin}-{batch_id}-{unique_id}"

                child_handle = await workflow.start_child_workflow(
                    VINProcessorWorkflow.run,
                    args=[vin_data],
                    id=child_id,
                    # ERROR HANDLING: Set appropriate retry policy for child workflows
                    # retry_policy=RetryPolicy(maximum_attempts=3)
                )
                child_handles.append(child_handle)

            total_vins_processed += len(vins)

            # RATE LIMITING: This 5-second delay controls throughput
            # At 50 VINs per batch every 5 seconds = 600 VINs/minute
            #
            # For more sophisticated rate limiting:
            # 1. Adjust delay based on command_type:
            #    - VEHICLE_COMMAND: 5 seconds (600/min)
            #    - BACKOFFICE_UPDATE: 1 second (3000/min)
            # 2. Use Temporal rate limiters for more precise control
            # 3. Implement dynamic throttling based on downstream system health
            #
            # Example dynamic throttling:
            # if all(v.command_type == CommandType.VEHICLE_COMMAND for v in vins):
            #     delay = 5  # Slower for vehicle commands
            # else:
            #     delay = 1  # Faster for back-office updates
            #
            workflow.logger.info("Waiting 5 seconds before fetching next batch (rate limiting)")
            await asyncio.sleep(5)

            # OPTIONAL: Wait for current batch to complete before fetching next
            # This is a design choice - you can either:
            # A) Let child workflows run async (better for throughput)
            # B) Wait for completion (better for controlled concurrency)
            #
            # To wait for completion, uncomment below:
            # results = await asyncio.gather(*child_handles, return_exceptions=True)
            # for result in results:
            #     if isinstance(result, Exception):
            #         failed += 1
            #     elif result.status == ProcessingStatus.COMPLETED:
            #         successful += 1
            #     else:
            #         failed += 1

        # Calculate duration
        end_time = workflow.now()
        duration = (end_time - start_time).total_seconds()

        workflow.logger.info(
            f"Batch processing completed for batch_id: {batch_id}. "
            f"Total VINs: {total_vins_processed}, Duration: {duration}s"
        )

        # Note: If child workflows are async, these counts will be estimates
        # For accurate counts, query child workflow results or wait for completion
        return BatchProcessingResult(
            batch_id=batch_id,
            total_vins_processed=total_vins_processed,
            successful=successful,
            failed=failed,
            duration_seconds=duration
        )
