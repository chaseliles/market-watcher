@echo off
rem Starts the watcher hidden. Safe to run repeatedly: a second copy exits because the dashboard port is taken.
start "" /B pythonw "%~dp0watcher.py"
