#!/bin/bash

# Configuration
# Usage: ./run_test_client.sh [USERNAME] [SERVER_URL]
USERNAME=${1:-"user1"}
SERVER_URL=${2:-"http://localhost:5000"}

# Setup unique test directories for this client
# Uses the current directory as the root, avoiding hardcoded paths
TEST_ROOT="$(pwd)/test_data"

export TEST_CLIENT_USERNAME="$USERNAME"
export TEST_CLIENT_BASE_DIR="$TEST_ROOT/$USERNAME/storage"
export TEST_CLIENT_DL_DIR="$TEST_ROOT/$USERNAME/downloads"

# Print setup configuration for the user
echo "=================================================="
echo "  Starting Socket Test Client for $USERNAME"
echo "=================================================="
echo " Username      : $TEST_CLIENT_USERNAME"
echo " Base Dir      : $TEST_CLIENT_BASE_DIR"
echo " Download Dir  : $TEST_CLIENT_DL_DIR"
echo " Server URL    : $SERVER_URL"
echo "=================================================="

# Ensure directories exist right away so we don't have issues
# mkdir -p keeps existing folders and does not replace them
mkdir -p "$TEST_CLIENT_BASE_DIR/sent"
mkdir -p "$TEST_CLIENT_BASE_DIR/received"
mkdir -p "$TEST_CLIENT_DL_DIR"

# Run the client script
# Because we successfully populated the environment variables, the python script 
# will auto-adopt these paths and the user won't need to choose Option 1!
python3 socket_test_client.py "$SERVER_URL"
