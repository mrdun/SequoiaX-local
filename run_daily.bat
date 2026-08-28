@echo off
rem Sequoia-X 日常运行包装器（每日收盘后增量更新 + 策略 + 飞书推送）
cd /d C:\Users\mrdun\github\Sequoia-X
"%USERPROFILE%\AppData\Local\hermes\bin\uv.exe" run python main.py >> daily.log 2>&1
