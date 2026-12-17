# Security Policy

## Reporting a vulnerability
**Do not open a public issue.** Report it privately through GitHub: **Security → Report a
vulnerability** on this repository (private vulnerability reporting).

Include affected versions, reproduction steps and impact. We will:
- acknowledge within **3 business days**;
- give an initial assessment within **10 business days**;
- coordinate a fix and disclosure date with you (default embargo: 90 days);
- credit you in the advisory unless you prefer otherwise.

## Supported versions
Before 1.0, only the latest minor release receives security fixes.

## Scope notes
- Direct S3 access to Lance datasets bypasses the service's tenant checks by design. Restrict it
  with IAM policies or S3 Access Points per tenant prefix.
- Do not run services with object-store credentials that can write outside their own prefix.
