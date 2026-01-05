"""
Temporal Activities for GM Batch Processing POC.
All activities are mocked/no-op for demonstration purposes.
"""
import asyncio
import random
from typing import List
from temporalio import activity

from shared import (
    VINData,
    ConsentResult,
    PublishResult,
    DomainResponse,
    CommandType,
    ProcessingStatus,
)


@activity.defn
async def get_next_batch_from_bff(batch_id: str, batch_size: int, iteration: int = 0) -> List[VINData]:
    """
    Fetch the next batch of VINs from BFF.

    In production, this would:
    - Make REST call to BFF endpoint (e.g., GET /api/batch/{batch_id}/next?size={batch_size})
    - BFF returns up to 50 VINs that are ready for processing
    - Returns empty list when no more VINs available

    Args:
        batch_id: The batch identifier
        batch_size: Maximum number of VINs to fetch (typically 50)
        iteration: Which fetch iteration this is (0-indexed, passed from workflow)

    Returns:
        List of VINData objects to process
    """
    activity.logger.info(f"Fetching next batch from BFF: batch_id={batch_id}, size={batch_size}, iteration={iteration}")

    # Mock: Simulate REST call delay
    await asyncio.sleep(0.5)

    # Mock: Return some sample VINs (simulating decreasing availability)
    # In real implementation, this would parse BFF response
    # Simulate running out of VINs after 3 iterations
    if iteration >= 3:
        # No more VINs to process
        activity.logger.info("No more VINs available from BFF")
        return []

    # Return mock VINs - decrease quantity with each iteration
    max_vins = max(1, 10 - (iteration * 3))  # Start with ~10, decrease each iteration
    num_vins = min(batch_size, random.randint(1, max_vins))
    vins = [
        VINData(
            vin=f"1HGBH41JXMN{100000 + (iteration * 100) + i}",  # Unique VINs per iteration
            command=f"command_{random.choice(['unlock', 'lock', 'start'])}",
            command_type=CommandType.VEHICLE_COMMAND.value,  # Use string value for serialization
            batch_id=batch_id,
            additional_params={"priority": "normal"}
        )
        for i in range(num_vins)
    ]

    activity.logger.info(f"Retrieved {len(vins)} VINs from BFF")
    return vins


@activity.defn
async def check_consent(vin: str) -> ConsentResult:
    """
    Check if consent exists for the VIN.

    In production, this would:
    - Make REST call to consent service
    - Verify user has granted permission for this operation
    - Return consent status

    ERROR HANDLING: Add retry policy in workflow for transient failures
    RATE LIMITING: This call may need to be throttled depending on consent service capacity

    Args:
        vin: Vehicle Identification Number

    Returns:
        ConsentResult with consent status
    """
    activity.logger.info(f"Checking consent for VIN: {vin}")

    # Mock: Simulate REST call delay
    await asyncio.sleep(0.3)

    # Mock: 90% of VINs have consent
    has_consent = random.random() > 0.1

    result = ConsentResult(
        vin=vin,
        has_consent=has_consent,
        reason=None if has_consent else "User has not granted consent"
    )

    activity.logger.info(f"Consent check result for {vin}: {has_consent}")
    return result


@activity.defn
async def publish_to_eventhub(vin: str, command: str, command_type: str) -> PublishResult:
    """
    Publish CAF message to the appropriate EventHub topic based on command.

    In production, this would:
    - Determine target topic based on command type/domain
    - Format CAF message according to domain specs
    - Publish to EventHub topic
    - Return message ID for correlation

    RATE LIMITING: Critical - Vehicle commands must be throttled to ~300-600/min
    Configure different rates based on command_type:
    - VEHICLE_COMMAND: 600/min max (connects to actual vehicle)
    - BACKOFFICE_UPDATE: 1000s/min (database operations)
    - PROFILE_FIX: 1000s/min

    Args:
        vin: Vehicle Identification Number
        command: Command to execute
        command_type: Type of command (affects rate limiting)

    Returns:
        PublishResult with message ID and topic info
    """
    activity.logger.info(f"Publishing to EventHub: VIN={vin}, command={command}, type={command_type}")

    # Mock: Simulate EventHub publish delay
    await asyncio.sleep(0.2)

    # Mock: Determine topic based on command type
    topic_map = {
        "vehicle_command": "vehicle-commands-topic",
        "backoffice_update": "backoffice-updates-topic",
        "profile_fix": "profile-fixes-topic",
    }

    topic = topic_map.get(command_type, "default-topic")
    message_id = f"msg-{vin}-{random.randint(10000, 99999)}"

    result = PublishResult(
        vin=vin,
        message_id=message_id,
        topic=topic,
        success=True
    )

    activity.logger.info(f"Published message {message_id} to topic {topic}")
    return result


@activity.defn
async def wait_for_eventhub_response(vin: str, message_id: str) -> DomainResponse:
    """
    Wait for response from domain via EventHub.

    In production, this would:
    - Listen to response topic on EventHub
    - Filter messages for this specific VIN/message_id
    - Handle success/failure responses from domain
    - Implement timeout for unresponsive domains

    This activity demonstrates long-running activity pattern with heartbeats.

    ERROR HANDLING:
    - Set appropriate start_to_close_timeout (e.g., 5 minutes)
    - Use heartbeat_timeout to detect stuck activities
    - Activity should send heartbeats while waiting
    - Retry on transient EventHub connection failures

    Args:
        vin: Vehicle Identification Number
        message_id: Correlation ID from publish step

    Returns:
        DomainResponse with success/failure status
    """
    activity.logger.info(f"Waiting for EventHub response: VIN={vin}, message_id={message_id}")

    # Mock: Simulate waiting for response with heartbeats
    max_wait_time = 10  # seconds
    heartbeat_interval = 2

    for i in range(0, max_wait_time, heartbeat_interval):
        # In production, this would check EventHub for messages
        await asyncio.sleep(heartbeat_interval)

        # Send heartbeat to Temporal to show activity is still alive
        activity.heartbeat(f"Still waiting for response... ({i}s)")

        # Mock: Simulate receiving response after random delay
        if i >= 4:  # Simulate response after ~4-6 seconds
            break

    # Mock: 95% success rate
    is_success = random.random() > 0.05

    response = DomainResponse(
        vin=vin,
        message_id=message_id,
        status=ProcessingStatus.COMPLETED.value if is_success else ProcessingStatus.FAILED.value,
        details={"processed_at": "2025-12-29T12:00:00Z"} if is_success else {"error": "Vehicle unreachable"}
    )

    activity.logger.info(f"Received response for {vin}: {response.status}")
    return response


@activity.defn
async def update_bff_status(vin: str, status: str, details: dict = None) -> bool:
    """
    Update BFF with final processing status for the VIN.

    In production, this would:
    - Make REST call to BFF to update VIN status in database
    - Mark VIN as completed/failed
    - Store any response details
    - Enable UI to show updated status

    Args:
        vin: Vehicle Identification Number
        status: Final processing status
        details: Additional details about the processing result

    Returns:
        True if update successful
    """
    activity.logger.info(f"Updating BFF status: VIN={vin}, status={status}")

    # Mock: Simulate REST call delay
    await asyncio.sleep(0.2)

    # Mock: Update always succeeds
    activity.logger.info(f"Successfully updated status for {vin}")
    return True
