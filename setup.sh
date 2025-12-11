#!/bin/bash
# Setup script for MariaDB to ClickHouse replication

set -e

echo "MariaDB to ClickHouse Replication Setup"
echo "========================================"
echo ""

# Check if config.json exists
if [ ! -f "config.json" ]; then
    echo "Creating config.json from template..."
    cp config.json.example config.json
    echo ""
    echo "⚠️  Please edit config.json with your database credentials before running!"
    echo ""
else
    echo "✓ config.json already exists"
fi

# Check Python
if command -v python3 &> /dev/null; then
    PYTHON_VERSION=$(python3 --version)
    echo "✓ Python found: $PYTHON_VERSION"
else
    echo "✗ Python 3 not found. Please install Python 3.8+"
    exit 1
fi

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "Creating virtual environment..."
    python3 -m venv venv
    echo "✓ Virtual environment created"
fi

# Activate virtual environment
echo "Activating virtual environment..."
source venv/bin/activate

# Install dependencies
echo "Installing dependencies..."
pip install -q --upgrade pip
pip install -q -r requirements.txt
echo "✓ Dependencies installed"

echo ""
echo "Setup complete!"
echo ""
echo "Next steps:"
echo "1. Edit config.json with your database credentials"
echo "2. (Optional) Run initial_sync.py for bulk data transfer:"
echo "   python initial_sync.py"
echo "3. Start replication:"
echo "   python replicate.py"
echo ""
