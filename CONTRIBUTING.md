# Contributing to TDengine to InfluxDB Migration Tool

Thank you for your interest in contributing! This document provides guidelines for contributing to this project.

## How to Contribute

### Reporting Bugs

If you find a bug, please create an issue with:
- Clear description of the problem
- Steps to reproduce
- Expected vs actual behavior
- Environment details (Spark version, TDengine version, InfluxDB version)
- Relevant logs or error messages

### Suggesting Enhancements

Enhancement suggestions are welcome! Please create an issue with:
- Clear description of the enhancement
- Use case and benefits
- Possible implementation approach

### Pull Requests

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make your changes
4. Add tests if applicable
5. Commit your changes (`git commit -m 'Add amazing feature'`)
6. Push to the branch (`git push origin feature/amazing-feature`)
7. Open a Pull Request

### Code Style

- Follow Scala best practices
- Use meaningful variable and function names
- Add comments for complex logic
- Keep functions focused and concise

### Testing

- Test your changes with different data volumes
- Verify performance impact
- Test on both local and cluster modes if possible

## Development Setup

```bash
# Clone the repository
git clone https://github.com/yourusername/tdengine-influxdb3-migration.git
cd tdengine-influxdb3-migration

# Build the project
mvn clean package

# Run tests
mvn test
```

## Questions?

Feel free to open an issue for any questions or discussions.

Thank you for contributing! 🎉
