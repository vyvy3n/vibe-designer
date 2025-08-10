#!/bin/bash

# CSS Theme Management API 启动脚本
# 使用 uvicorn 运行 FastAPI 应用

echo "Starting CSS Theme Management API..."
echo "API documentation will be available at:"
echo "  - Swagger UI: http://localhost:8000/docs"
echo "  - ReDoc: http://localhost:8000/redoc"
echo "  - Health check: http://localhost:8000/health"
echo ""

# 启动 FastAPI 应用
uvicorn workflow.main:app --host 0.0.0.0 --port 8000 --reload --log-level info
