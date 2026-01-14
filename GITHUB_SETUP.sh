#!/bin/bash

# GitHub Repository Setup Script
# Replace YOUR_GITHUB_USERNAME with your actual GitHub username

GITHUB_USERNAME="YOUR_GITHUB_USERNAME"
REPO_NAME="tdengine-influxdb3-migration"

echo "=== GitHub Repository Setup ==="
echo ""
echo "1. Create a new repository on GitHub:"
echo "   - Go to https://github.com/new"
echo "   - Repository name: $REPO_NAME"
echo "   - Description: High-performance data migration from TDengine to InfluxDB 3.0 using Apache Spark"
echo "   - Public or Private: Your choice"
echo "   - Do NOT initialize with README, .gitignore, or license"
echo ""
echo "2. After creating the repository, run these commands:"
echo ""
echo "cd /home/ubuntu/tdengine-influxdb3-migration-github"
echo "git remote add origin https://github.com/$GITHUB_USERNAME/$REPO_NAME.git"
echo "git branch -M main"
echo "git push -u origin main"
echo ""
echo "3. Or use SSH (if you have SSH keys configured):"
echo ""
echo "git remote add origin git@github.com:$GITHUB_USERNAME/$REPO_NAME.git"
echo "git branch -M main"
echo "git push -u origin main"
echo ""
echo "=== Repository is ready at: /home/ubuntu/tdengine-influxdb3-migration-github ==="
