# Security Policy

## Supported Versions

We take the security of the High-Availability-Hadoop project seriously. This project provides automation utilities for Hadoop high availability setup, and we are committed to addressing security vulnerabilities in a responsible manner.

| Version | Supported          |
| ------- | ------------------ |
| Latest  | :white_check_mark: |

## Reporting a Vulnerability

We appreciate the security research community's efforts in responsibly disclosing vulnerabilities. If you believe you have found a security vulnerability in this project, please report it to us through the following channels:

### How to Report

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Instead, please send an email to: **security@infosys.com**

Include the following information in your report:
- A clear description of the vulnerability
- Steps to reproduce the issue
- Potential impact of the vulnerability
- Any suggested fixes or mitigations
- Your contact information for follow-up questions

### What to Expect

When you report a vulnerability, here's what you can expect:

1. **Acknowledgment**: We will acknowledge receipt of your vulnerability report within 48 hours.

2. **Initial Response**: We will provide an initial response within 5 business days indicating:
   - Whether we have accepted or declined the report
   - An expected timeline for addressing the vulnerability
   - Any additional information we may need

3. **Investigation**: Our security team will investigate the reported vulnerability and determine:
   - The scope and impact of the vulnerability
   - Appropriate remediation steps
   - Timeline for releasing a fix

4. **Resolution**: We will work to resolve confirmed vulnerabilities in a timely manner:
   - Critical vulnerabilities: Within 30 days
   - High severity vulnerabilities: Within 60 days
   - Medium/Low severity vulnerabilities: Within 90 days

5. **Disclosure**: After a fix has been released, we will work with you on coordinated disclosure:
   - We prefer a 90-day disclosure timeline from the initial report
   - We will credit you for the discovery (unless you prefer to remain anonymous)
   - We may publish a security advisory detailing the issue and fix

### Scope

This security policy applies to:
- All Python scripts and automation tools in this repository
- Configuration files and setup scripts
- Documentation that may contain security-sensitive information

### Out of Scope

The following are generally outside the scope of this security policy:
- Issues in third-party dependencies (please report to the respective maintainers)
- General security best practices or hardening recommendations
- Issues that require physical access to systems
- Social engineering attacks

### Security Best Practices for Users

When using this Hadoop HA automation utility, please consider the following security practices:

1. **Network Security**: Ensure proper firewall configurations and network segmentation
2. **SSH Security**: Use strong SSH keys and disable password authentication
3. **File Permissions**: Set appropriate file permissions for configuration files
4. **Regular Updates**: Keep Hadoop, Python, and system packages up to date
5. **Monitoring**: Implement proper logging and monitoring for your Hadoop cluster

### Contact Information

For security-related questions or concerns, please contact:
- **Security Team**: security@infosys.com
- **Project Maintainers**: Please use the security email for security issues

### Recognition

We believe in recognizing security researchers who help improve the security of our projects. Researchers who responsibly disclose vulnerabilities may be acknowledged in:
- Security advisories
- Project documentation
- Hall of fame (if established)

Thank you for helping us keep the High-Availability-Hadoop project secure!

---

*This security policy is effective as of September 2025 and may be updated periodically to reflect our current security practices.*