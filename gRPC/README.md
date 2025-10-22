# Task Distributor with Priority Queue and Real-Time Monitoring

## Overview

This project implements a **Task Distributor** system with a **priority-based task queue**, where tasks are assigned dynamically to agents based on priority. The tasks can be either **paid** or **free**, and the priority is determined by various factors:
- **User tier**: Paid tasks always have higher priority than free tasks.
- **Processing time**: Shorter tasks have higher priority.
- **Aging effect**: Tasks that have been in the queue longer gradually increase in priority.

Additionally, the system allows **real-time monitoring** of the task queue. The monitor refreshes and displays the current state of the queue whenever tasks are added.

## Features

- **Task Prioritization**:
  - Paid tasks always have higher priority than free tasks.
  - Shorter tasks have higher priority.
  - Older tasks move up in priority based on waiting time.

- **Real-Time Monitoring**:
  - Displays the task queue dynamically as tasks are added or completed.
  - Tasks are added gradually to simulate real-world task generation.
  
- **gRPC Integration**:
  - Communication between agents and distributor is handled using gRPC.
  - The system supports task assignment (`GetTask`), task completion reporting (`ReportCompletion`), and task listing (`ListTasks`).

## Installation

1. Clone the repository:
   ```bash
   git clone https://github.com/Riffat-Khan/gRPC-distributor-agent-task.git
   cd gRPC
