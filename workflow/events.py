"""
Event sourcing models and utilities for SSE (Server-Sent Events) support.

Provides event models, patterns, and emitter utilities for streaming workflow
execution logs and results to frontend clients.
"""

import json
import asyncio
from enum import Enum
from typing import Optional, Dict, Any, AsyncGenerator, Callable
from asyncio import Queue
from datetime import datetime

from pydantic import BaseModel, Field

from common.utils.logger import get_logger

logger = get_logger(__name__)


class EventType(str, Enum):
    """
    Types of SSE events that can be sent to clients.
    """
    STEP = "step"
    RESULT = "result"
    ERROR = "error"


class LogPattern(str, Enum):
    """
    Log patterns for frontend styling and categorization.
    
    These patterns help the frontend apply appropriate colors and styling
    to different types of log messages.
    """
    INFO = "info"          # General information - blue/default color
    SUCCESS = "success"    # Success messages - green color
    WARNING = "warning"    # Warning messages - yellow/orange color
    ERROR = "error"        # Error messages - red color
    PROGRESS = "progress"  # Progress indicators - blue with animation
    STAGE = "stage"        # Stage headers - bold/highlighted


class StepEvent(BaseModel):
    """
    Model for step events containing log information.
    """
    
    event_type: EventType = Field(default=EventType.STEP, description="Type of the event")
    pattern: LogPattern = Field(..., description="Pattern for frontend styling")
    message: str = Field(..., description="Log message content")
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat(), description="UTC timestamp")
    stage: Optional[str] = Field(default=None, description="Current workflow stage")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class WorkflowResult(BaseModel):
    """
    Model for the final workflow result containing all execution information.
    
    This model contains all the information needed for subsequent API calls
    and frontend display.
    """
    
    success: bool = Field(..., description="Whether the workflow completed successfully")
    repository_url: str = Field(..., description="GitHub repository URL that was processed")
    cloned_path: str = Field(..., description="Local path where repository was cloned")
    
    # Project information
    project_name: str = Field(..., description="Name of the project (from repository)")
    is_frontend_project: bool = Field(..., description="Whether project is identified as frontend")
    ui_frameworks_info: str = Field(..., description="Information about UI frameworks detected")
    
    # Directory paths
    design_directory_path: str = Field(..., description="Path to .design directory")
    themes_directory_path: str = Field(..., description="Path to themes directory")
    main_css_path: str = Field(..., description="Path to main CSS file")
    
    # Server information
    server_hostname: str = Field(..., description="Development server hostname")
    server_port: int = Field(..., description="Development server port")
    server_url: str = Field(..., description="Full URL to access the development server")
    
    # Commands
    start_command: str = Field(..., description="Command to start the development server")
    build_command: str = Field(..., description="Command to build the project")
    eslint_fix_command: str = Field(..., description="ESLint fix command if available")
    
    # Processing statistics
    processed_file_count: int = Field(..., description="Number of frontend files processed")
    generated_themes_count: int = Field(..., description="Number of theme variations generated")
    
    # Execution timing
    execution_start_time: str = Field(..., description="Workflow execution start time")
    execution_end_time: str = Field(..., description="Workflow execution end time")
    total_execution_time_seconds: float = Field(..., description="Total execution time in seconds")
    
    # Error information (if failed)
    error_message: Optional[str] = Field(default=None, description="Error message if workflow failed")
    failed_stage: Optional[str] = Field(default=None, description="Stage where workflow failed")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ResultEvent(BaseModel):
    """
    Model for result events containing final workflow results.
    """
    
    event_type: EventType = Field(default=EventType.RESULT, description="Type of the event")
    data: WorkflowResult = Field(..., description="Final workflow result data")
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat(), description="UTC timestamp")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ErrorEvent(BaseModel):
    """
    Model for error events when workflow fails.
    """
    
    event_type: EventType = Field(default=EventType.ERROR, description="Type of the event")
    error_message: str = Field(..., description="Error message")
    stage: Optional[str] = Field(default=None, description="Stage where error occurred")
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat(), description="UTC timestamp")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class EventEmitter:
    """
    Event emitter for sending SSE events to connected clients.
    
    This class manages the queue of events and provides methods for
    emitting different types of events during workflow execution.
    """
    
    def __init__(self):
        self.event_queue: Queue = Queue()
        self.is_active = True
        logger.info("EventEmitter initialized")
    
    async def emit_step(
        self, 
        message: str, 
        pattern: LogPattern = LogPattern.INFO, 
        stage: Optional[str] = None
    ) -> None:
        """
        Emit a step event with log information.
        
        Args:
            message: Log message to send
            pattern: Pattern for frontend styling
            stage: Current workflow stage
        """
        if not self.is_active:
            return
            
        event = StepEvent(
            pattern=pattern,
            message=message,
            stage=stage
        )
        
        await self.event_queue.put(event)
        logger.debug(f"Emitted step event: {message[:100]}...")
    
    async def emit_result(self, result: WorkflowResult) -> None:
        """
        Emit a result event with final workflow results.
        
        Args:
            result: Final workflow result data
        """
        if not self.is_active:
            return
            
        event = ResultEvent(data=result)
        await self.event_queue.put(event)
        logger.info("Emitted final result event")
    
    async def emit_error(self, error_message: str, stage: Optional[str] = None) -> None:
        """
        Emit an error event when workflow fails.
        
        Args:
            error_message: Error message to send
            stage: Stage where error occurred
        """
        if not self.is_active:
            return
            
        event = ErrorEvent(
            error_message=error_message,
            stage=stage
        )
        
        await self.event_queue.put(event)
        logger.info(f"Emitted error event: {error_message}")
    
    async def get_events(self) -> AsyncGenerator[str, None]:
        """
        Get events from the queue as SSE-formatted strings.
        
        Yields:
            SSE-formatted event strings
        """
        logger.info("Starting event stream")
        
        try:
            while self.is_active:
                try:
                    # Wait for an event with timeout
                    event = await asyncio.wait_for(self.event_queue.get(), timeout=1.0)
                    
                    # Format as SSE
                    event_json = event.model_dump_json()
                    sse_data = f"event: {event.event_type}\ndata: {event_json}\n\n"
                    
                    yield sse_data
                    
                except asyncio.TimeoutError:
                    # Send heartbeat to keep connection alive
                    heartbeat = "event: heartbeat\ndata: {}\n\n"
                    yield heartbeat
                    
                except Exception as e:
                    logger.error(f"Error in event stream: {e}")
                    break
                    
        except Exception as e:
            logger.error(f"Event stream error: {e}")
            
        finally:
            logger.info("Event stream ended")
    
    def stop(self) -> None:
        """
        Stop the event emitter and close the event stream.
        """
        self.is_active = False
        logger.info("EventEmitter stopped")


# Global registry for active event emitters
_active_emitters: Dict[str, EventEmitter] = {}


def create_emitter(session_id: str) -> EventEmitter:
    """
    Create a new event emitter for a session.
    
    Args:
        session_id: Unique session identifier
        
    Returns:
        EventEmitter instance
    """
    emitter = EventEmitter()
    _active_emitters[session_id] = emitter
    logger.info(f"Created event emitter for session: {session_id}")
    return emitter


def get_emitter(session_id: str) -> Optional[EventEmitter]:
    """
    Get an existing event emitter for a session.
    
    Args:
        session_id: Session identifier
        
    Returns:
        EventEmitter instance or None if not found
    """
    return _active_emitters.get(session_id)


def remove_emitter(session_id: str) -> None:
    """
    Remove and stop an event emitter for a session.
    
    Args:
        session_id: Session identifier
    """
    if session_id in _active_emitters:
        emitter = _active_emitters[session_id]
        emitter.stop()
        del _active_emitters[session_id]
        logger.info(f"Removed event emitter for session: {session_id}")


class LogPatternDetector:
    """
    Utility class for detecting log patterns from log messages.
    
    This helps automatically categorize log messages into appropriate
    patterns for frontend styling.
    """
    
    @staticmethod
    def detect_pattern(message: str) -> LogPattern:
        """
        Detect the appropriate log pattern from a message.
        
        Args:
            message: Log message to analyze
            
        Returns:
            LogPattern for the message
        """
        message_lower = message.lower()
        
        # Stage patterns
        if any(keyword in message_lower for keyword in ["stage", "step", "starting", "completed", "====", "---"]):
            return LogPattern.STAGE
            
        # Success patterns
        if any(keyword in message_lower for keyword in ["success", "completed", "finished", "done", "✓"]):
            return LogPattern.SUCCESS
            
        # Error patterns
        if any(keyword in message_lower for keyword in ["error", "failed", "exception", "✗", "fatal"]):
            return LogPattern.ERROR
            
        # Warning patterns
        if any(keyword in message_lower for keyword in ["warning", "warn", "caution", "⚠"]):
            return LogPattern.WARNING
            
        # Progress patterns
        if any(keyword in message_lower for keyword in ["processing", "generating", "building", "installing", "..."]):
            return LogPattern.PROGRESS
            
        # Default to info
        return LogPattern.INFO
