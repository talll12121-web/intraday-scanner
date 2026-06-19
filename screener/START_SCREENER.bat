@echo off
echo ================================================
echo IBKR Stock Screener Startup
echo ================================================
echo.
echo Installing required packages...
python -m pip install --upgrade pip
pip install -r requirements.txt
echo.
echo Starting server...
echo.
python ibkr_screener_server.py
pause
