@echo off
cd /d "%~dp0"
echo [m2c] 检查 Python ...
python --version >nul 2>&1
if errorlevel 1 (
  echo 未找到 python，请先安装 Python 3.9+（python.org，安装时勾选 Add to PATH）
  pause
  exit /b 1
)
echo [m2c] 检查依赖（fastapi / uvicorn / qrcode）...
python -m pip install -q -r requirements.txt
if errorlevel 1 (
  echo 依赖安装失败，请检查网络后重试
  pause
  exit /b 1
)
echo [m2c] 启动中，浏览器打开 http://127.0.0.1:8000
echo [m2c] 关闭此窗口即停止服务
python server.py
pause
