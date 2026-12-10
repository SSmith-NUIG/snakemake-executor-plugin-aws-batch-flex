# Security policy

## Reporting a vulnerability

Please report a vulnerability privately, using GitHub's "Report a vulnerability" button on the
repository's Security tab. Please do not open a public issue for it.

You can expect a first reply within about a week. Only the latest release is supported.

## Scope

The plugin runs jobs in your own AWS account with the permissions of the IAM roles that its Terraform
creates. If you find a way to make a job use more permissions than those roles grant, or a way to run
code in someone else's job, that is in scope.
