"""
FastAPI main application for CSS theme management operations.

Provides REST API endpoints for generating CSS themes, listing existing themes,
applying themes to main CSS files, and streaming workflow execution via SSE.
"""

import json
import uuid
import asyncio
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime

from fastapi import FastAPI, HTTPException, status, BackgroundTasks
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from common.utils.logger import get_logger
from workflow.service.css_generator_agent import (
    css_generator_agent,
    CssFileReadError,
    ThemesDirectoryError,
    ThemeGenerationError,
    CssGeneratorResult
)
from workflow.service.css_apply_agent import (
    css_apply_agent,
    ThemeFileNotFoundError,
    MainCssFileNotFoundError,
    CssApplyError
)
from workflow.events import (
    EventEmitter,
    WorkflowResult,
    LogPattern,
    create_emitter,
    get_emitter,
    remove_emitter,
    LogPatternDetector
)
from workflow.service.main import MainWorkflow

logger = get_logger(__name__)

# FastAPI application instance
app = FastAPI(
    title="CSS Theme Management API",
    description="API for generating, listing, and applying CSS themes for frontend projects with SSE workflow streaming",
    version="1.0.0"
)

# API error messages
ERROR_THEMES_DIRECTORY_NOT_FOUND = "Themes directory not found or inaccessible"
ERROR_CSS_FILE_NOT_FOUND = "Original CSS file not found or inaccessible"
ERROR_THEME_GENERATION_FAILED = "Theme generation process failed"
ERROR_THEME_APPLICATION_FAILED = "Theme application process failed"
ERROR_THEME_FILE_NOT_FOUND = "Target theme file not found"
ERROR_MAIN_CSS_NOT_FOUND = "Main CSS file not found"
ERROR_THEMES_SCAN_FAILED = "Failed to scan themes directory"
ERROR_WORKFLOW_EXECUTION_FAILED = "Workflow execution failed"
ERROR_INVALID_GITHUB_URL = "Invalid GitHub repository URL"


class StartWorkflowRequest(BaseModel):
    """
    Request model for starting the main workflow via SSE.
    """
    
    github_repo_url: str = Field(
        ...,
        description="GitHub repository HTTPS URL to clone and process",
        example="https://github.com/user/repository.git"
    )
    workspace_root: Optional[str] = Field(
        default=None,
        description="Custom workspace root directory (optional, uses default if not specified)",
        example="/workspace/custom"
    )

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class StartWorkflowResponse(BaseModel):
    """
    Response model for workflow start operation.
    """
    
    session_id: str = Field(..., description="Unique session ID for tracking the workflow")
    message: str = Field(..., description="Confirmation message")
    sse_url: str = Field(..., description="URL to connect for SSE events")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class GenerateThemesRequest(BaseModel):
    """
    Request model for generating new CSS theme variations.
    
    Contains the parameters needed to call css_generator_agent function
    for creating multiple color theme variations.
    """
    
    themes_directory_path: str = Field(
        ...,
        description="Path to the themes directory where JSON and CSS files are stored",
        example="/workspace/project/themes"
    )
    original_css_file_path: str = Field(
        ...,
        description="Path to the original CSS file to base variations on",
        example="/workspace/project/themes/original.css"
    )

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class GenerateThemesResponse(BaseModel):
    """
    Response model for theme generation operation.
    """
    
    success: bool = Field(..., description="Whether the operation was successful")
    generated_count: int = Field(..., description="Number of generated theme variations")
    themes_directory_path: str = Field(..., description="Path where themes are written")
    message: str = Field(..., description="Success or error message")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ThemeInfo(BaseModel):
    """
    Model representing a single theme file information.
    """
    
    css_filename: str = Field(..., description="The CSS filename without extension")
    css_description: Dict[str, Any] = Field(..., description="JSON content of the theme file")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ListThemesResponse(BaseModel):
    """
    Response model for listing themes operation.
    """
    
    success: bool = Field(..., description="Whether the operation was successful")
    themes_count: int = Field(..., description="Number of themes found")
    themes: List[ThemeInfo] = Field(..., description="List of theme information")
    message: str = Field(..., description="Success or error message")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ApplyThemeRequest(BaseModel):
    """
    Request model for applying a specific theme to main CSS file.
    
    Contains the parameters needed to call css_apply_agent function
    for copying theme content to main CSS file.
    """
    
    themes_directory_path: str = Field(
        ...,
        description="Path to the themes directory containing theme CSS files",
        example="/workspace/project/themes"
    )
    theme_filename: str = Field(
        ...,
        description="Name of the target theme file (with or without .css extension)",
        example="dark_theme"
    )
    main_css_file_path: str = Field(
        ...,
        description="Path to the main CSS file that will be replaced",
        example="/workspace/project/src/styles/globals.css"
    )

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


class ApplyThemeResponse(BaseModel):
    """
    Response model for theme application operation.
    """
    
    success: bool = Field(..., description="Whether the operation was successful")
    theme_file_path: str = Field(..., description="Path of the applied theme file")
    main_css_file_path: str = Field(..., description="Path of the target main CSS file")
    message: str = Field(..., description="Success or error message")

    model_config = {
        "validate_assignment": True,
        "extra": "forbid"
    }


async def execute_main_workflow(session_id: str, github_repo_url: str, workspace_root: Optional[str] = None) -> None:
    """
    Execute the main workflow in background and emit events via SSE.
    
    Args:
        session_id: Unique session identifier
        github_repo_url: GitHub repository URL to process
        workspace_root: Optional custom workspace root
    """
    emitter = get_emitter(session_id)
    if not emitter:
        logger.error(f"No emitter found for session: {session_id}")
        return
    
    start_time = datetime.utcnow()
    
    try:
        await emitter.emit_step(
            "Starting main workflow execution",
            LogPattern.STAGE,
            "initialization"
        )
        
        # Create workflow instance with event emitter
        workflow = MainWorkflow(workspace_root=workspace_root, event_emitter=emitter)
        
        # Execute workflow with event emission
        await emitter.emit_step(
            f"Processing repository: {github_repo_url}",
            LogPattern.INFO,
            "initialization"
        )
        
        try:
            # Execute the async workflow with event support
            execution_data = await workflow.main_async(github_repo_url)
            
            # Create result from execution data
            result = WorkflowResult(
                success=execution_data.get('success', True),
                repository_url=execution_data.get('repository_url', github_repo_url),
                cloned_path=execution_data.get('cloned_path', ''),
                project_name=execution_data.get('project_name', ''),
                is_frontend_project=execution_data.get('is_frontend_project', False),
                ui_frameworks_info=execution_data.get('ui_frameworks_info', ''),
                design_directory_path=execution_data.get('design_directory_path', ''),
                themes_directory_path=execution_data.get('themes_directory_path', ''),
                main_css_path=execution_data.get('main_css_path', ''),
                server_hostname=execution_data.get('server_hostname', '0.0.0.0'),
                server_port=execution_data.get('server_port', 3000),
                server_url=execution_data.get('server_url', 'http://0.0.0.0:3000'),
                start_command=execution_data.get('start_command', ''),
                build_command=execution_data.get('build_command', ''),
                eslint_fix_command=execution_data.get('eslint_fix_command', ''),
                processed_file_count=execution_data.get('processed_file_count', 0),
                generated_themes_count=execution_data.get('generated_themes_count', 0),
                execution_start_time=execution_data.get('execution_start_time', start_time.isoformat()),
                execution_end_time=execution_data.get('execution_end_time', ''),
                total_execution_time_seconds=execution_data.get('total_execution_time_seconds', 0.0),
                error_message=execution_data.get('error_message'),
                failed_stage=execution_data.get('failed_stage')
            )
            
            await emitter.emit_result(result)
            
        except Exception as e:
            await emitter.emit_error(str(e), "workflow_execution")
            
    except Exception as e:
        logger.error(f"Error in workflow execution: {e}")
        await emitter.emit_error(str(e), "initialization")
    
    finally:
        # Clean up emitter after a delay
        await asyncio.sleep(5)
        remove_emitter(session_id)


@app.post(
    "/workflow/start",
    response_model=StartWorkflowResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Start main workflow execution",
    description="Start the complete GitHub repository processing workflow and return SSE connection details"
)
async def start_workflow(request: StartWorkflowRequest, background_tasks: BackgroundTasks) -> StartWorkflowResponse:
    """
    Start the main workflow execution in background and return SSE connection details.
    
    This endpoint initializes the complete repository processing workflow and returns
    connection information for streaming execution logs and results via SSE.
    
    Args:
        request: StartWorkflowRequest containing GitHub repository URL and optional workspace
        background_tasks: FastAPI background tasks manager
        
    Returns:
        StartWorkflowResponse: Session information and SSE connection details
        
    Raises:
        HTTPException: If request validation fails
    """
    logger.info("Received request to start main workflow")
    logger.info(f"Repository URL: {request.github_repo_url}")
    
    # Generate unique session ID
    session_id = str(uuid.uuid4())
    
    # Basic URL validation
    if not request.github_repo_url.startswith("https://github.com/"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ERROR_INVALID_GITHUB_URL
        )
    
    # Create event emitter for this session
    emitter = create_emitter(session_id)
    
    # Add background task
    background_tasks.add_task(
        execute_main_workflow,
        session_id,
        request.github_repo_url,
        request.workspace_root
    )
    
    logger.info(f"Started workflow execution for session: {session_id}")
    
    return StartWorkflowResponse(
        session_id=session_id,
        message="Workflow execution started successfully",
        sse_url=f"/workflow/events/{session_id}"
    )


@app.get(
    "/workflow/events/{session_id}",
    summary="Stream workflow execution events",
    description="Connect to this endpoint to receive real-time workflow execution events via SSE"
)
async def stream_workflow_events(session_id: str):
    """
    Stream workflow execution events via Server-Sent Events (SSE).
    
    This endpoint provides a persistent connection for receiving real-time
    updates about workflow execution progress and final results.
    
    Args:
        session_id: Unique session identifier from start_workflow endpoint
        
    Returns:
        StreamingResponse: SSE stream of workflow events
        
    Raises:
        HTTPException: If session not found
    """
    emitter = get_emitter(session_id)
    if not emitter:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session not found: {session_id}"
        )
    
    logger.info(f"Starting SSE stream for session: {session_id}")
    
    async def event_stream():
        try:
            async for event_data in emitter.get_events():
                yield event_data
        except Exception as e:
            logger.error(f"Error in SSE stream: {e}")
            yield f"event: error\ndata: {json.dumps({'error': str(e)})}\n\n"
    
    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Cache-Control"
        }
    )


@app.post(
    "/themes/generate",
    response_model=GenerateThemesResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Generate new CSS theme variations",
    description="Generate multiple color theme variations based on an original CSS file using OpenAI GPT-5 model"
)
async def generate_themes(request: GenerateThemesRequest) -> GenerateThemesResponse:
    """
    Generate new CSS theme variations based on an original CSS file.
    
    This endpoint calls the css_generator_agent function to create 5 new color theme
    variations using OpenAI's GPT-5 model. Each variation includes both a modified CSS
    file and a corresponding JSON description.
    
    Args:
        request: GenerateThemesRequest containing themes directory and original CSS file paths
        
    Returns:
        GenerateThemesResponse: Result of the theme generation operation
        
    Raises:
        HTTPException: If theme generation fails or required files are not found
    """
    logger.info("Received request to generate new CSS theme variations")
    logger.info(f"Themes directory: {request.themes_directory_path}")
    logger.info(f"Original CSS file: {request.original_css_file_path}")
    
    try:
        # Validate input paths before calling the agent
        themes_dir = Path(request.themes_directory_path)
        css_file = Path(request.original_css_file_path)
        
        if not themes_dir.exists():
            logger.error(f"Themes directory does not exist: {request.themes_directory_path}")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ERROR_THEMES_DIRECTORY_NOT_FOUND
            )
        
        if not css_file.exists():
            logger.error(f"Original CSS file does not exist: {request.original_css_file_path}")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ERROR_CSS_FILE_NOT_FOUND
            )
        
        # Call css_generator_agent to generate themes
        result = css_generator_agent(
            themes_directory_path=request.themes_directory_path,
            original_css_file_path=request.original_css_file_path
        )
        
        logger.info("Successfully generated CSS theme variations")
        
        return GenerateThemesResponse(
            success=True,
            generated_count=result.generated_count,
            themes_directory_path=result.themes_directory_path,
            message=result.message
        )
        
    except CssFileReadError as e:
        logger.error(f"CSS file read error: {e}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ERROR_CSS_FILE_NOT_FOUND
        )
    except ThemesDirectoryError as e:
        logger.error(f"Themes directory error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ERROR_THEMES_DIRECTORY_NOT_FOUND
        )
    except ThemeGenerationError as e:
        logger.error(f"Theme generation error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ERROR_THEME_GENERATION_FAILED
        )
    except Exception as e:
        logger.error(f"Unexpected error during theme generation: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"{ERROR_THEME_GENERATION_FAILED}: {str(e)}"
        )


@app.get(
    "/themes/list",
    response_model=ListThemesResponse,
    status_code=status.HTTP_200_OK,
    summary="List all available themes",
    description="Get a list of all theme JSON files in the themes directory with their descriptions"
)
async def list_themes(themes_directory_path: str) -> ListThemesResponse:
    """
    List all available theme files in the themes directory.
    
    This endpoint scans the themes directory for JSON files and returns their
    content along with corresponding CSS filenames.
    
    Args:
        themes_directory_path: Path to the themes directory containing theme files
        
    Returns:
        ListThemesResponse: List of themes with their descriptions
        
    Raises:
        HTTPException: If themes directory is not found or scanning fails
    """
    logger.info("Received request to list available themes")
    logger.info(f"Themes directory: {themes_directory_path}")
    
    try:
        themes_dir = Path(themes_directory_path)
        
        # Validate themes directory exists
        if not themes_dir.exists():
            logger.error(f"Themes directory does not exist: {themes_directory_path}")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ERROR_THEMES_DIRECTORY_NOT_FOUND
            )
        
        if not themes_dir.is_dir():
            logger.error(f"Themes path is not a directory: {themes_directory_path}")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ERROR_THEMES_DIRECTORY_NOT_FOUND
            )
        
        themes = []
        
        # Scan for JSON files in themes directory
        for json_file in themes_dir.glob("*.json"):
            try:
                # Read JSON content
                with open(json_file, 'r', encoding='utf-8') as file:
                    json_content = json.load(file)
                
                # Get filename without extension (CSS filename)
                css_filename = json_file.stem
                
                themes.append(ThemeInfo(
                    css_filename=css_filename,
                    css_description=json_content
                ))
                logger.info(f"Found theme: {css_filename}")
                
            except Exception as e:
                logger.warning(f"Failed to read JSON file {json_file}: {e}")
                continue
        
        logger.info(f"Successfully listed {len(themes)} themes")
        
        return ListThemesResponse(
            success=True,
            themes_count=len(themes),
            themes=themes,
            message=f"Successfully found {len(themes)} theme files"
        )
        
    except HTTPException:
        # Re-raise HTTP exceptions
        raise
    except Exception as e:
        logger.error(f"Unexpected error during theme listing: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"{ERROR_THEMES_SCAN_FAILED}: {str(e)}"
        )


@app.post(
    "/themes/apply",
    response_model=ApplyThemeResponse,
    status_code=status.HTTP_200_OK,
    summary="Apply a specific theme to main CSS file",
    description="Apply a theme by copying its content to replace the main CSS file content completely"
)
async def apply_theme(request: ApplyThemeRequest) -> ApplyThemeResponse:
    """
    Apply a specific theme to the main CSS file.
    
    This endpoint calls the css_apply_agent function to copy the content of a theme
    CSS file to replace the main CSS file content completely.
    
    Args:
        request: ApplyThemeRequest containing themes directory, theme filename, and main CSS file paths
        
    Returns:
        ApplyThemeResponse: Result of the theme application operation
        
    Raises:
        HTTPException: If theme application fails or required files are not found
    """
    logger.info("Received request to apply CSS theme")
    logger.info(f"Themes directory: {request.themes_directory_path}")
    logger.info(f"Target theme: {request.theme_filename}")
    logger.info(f"Main CSS file: {request.main_css_file_path}")
    
    try:
        # Validate input paths before calling the agent
        themes_dir = Path(request.themes_directory_path)
        main_css_file = Path(request.main_css_file_path)
        
        if not themes_dir.exists():
            logger.error(f"Themes directory does not exist: {request.themes_directory_path}")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ERROR_THEMES_DIRECTORY_NOT_FOUND
            )
        
        if not main_css_file.exists():
            logger.error(f"Main CSS file does not exist: {request.main_css_file_path}")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ERROR_MAIN_CSS_NOT_FOUND
            )
        
        # Call css_apply_agent to apply theme
        success = css_apply_agent(
            themes_directory_path=request.themes_directory_path,
            theme_filename=request.theme_filename,
            main_css_file_path=request.main_css_file_path
        )
        
        if not success:
            logger.error("Theme application returned False")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ERROR_THEME_APPLICATION_FAILED
            )
        
        # Construct theme file path for response
        theme_filename = request.theme_filename
        if not theme_filename.endswith('.css'):
            theme_filename = f"{theme_filename}.css"
        theme_file_path = str(themes_dir / theme_filename)
        
        logger.info("Successfully applied CSS theme")
        
        return ApplyThemeResponse(
            success=True,
            theme_file_path=theme_file_path,
            main_css_file_path=request.main_css_file_path,
            message=f"Theme '{request.theme_filename}' has been successfully applied to '{request.main_css_file_path}'"
        )
        
    except ThemeFileNotFoundError as e:
        logger.error(f"Theme file not found: {e}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ERROR_THEME_FILE_NOT_FOUND
        )
    except MainCssFileNotFoundError as e:
        logger.error(f"Main CSS file not found: {e}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ERROR_MAIN_CSS_NOT_FOUND
        )
    except CssApplyError as e:
        logger.error(f"CSS apply error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ERROR_THEME_APPLICATION_FAILED
        )
    except Exception as e:
        logger.error(f"Unexpected error during theme application: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"{ERROR_THEME_APPLICATION_FAILED}: {str(e)}"
        )


@app.get("/health", summary="Health check endpoint")
async def health_check():
    """
    Health check endpoint to verify API is running.
    
    Returns:
        dict: Simple health status message
    """
    return {"status": "healthy", "message": "CSS Theme Management API is running"}


if __name__ == "__main__":
    import uvicorn
    
    logger.info("Starting CSS Theme Management API server")
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
