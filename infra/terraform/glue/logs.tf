# The log groups Glue writes job logs to by default (Glue docs, "Monitoring AWS Glue using Amazon
# CloudWatch logs"): system, Spark daemon and Logger output go to /aws-glue/jobs/error, stdout and
# stderr to /aws-glue/jobs/output. Glue creates them on the first run with no expiry; creating them
# here (manage_log_groups = true) sets a 14-day retention (var.log_retention_days) and they go away with `cloud-glue-down`.
# /aws-glue/jobs/logs-v2 is not created here: the docs do not mention it.
#
# Two things to know before the first apply:
#  * this account is shared with edgarqa. If either group already exists (a Glue job ran in this
#    account before), the apply fails with ResourceAlreadyExistsException: import the group, or
#    decide that the other project's logs may go with this root's teardown.
#  * manage_log_groups defaults to false for that reason: with it off this file creates nothing.
#  * these two groups are account-wide, not per job: any other Glue job in the account writes to
#    them too, and the teardown removes their logs along with this project's.
resource "aws_cloudwatch_log_group" "glue" {
  for_each = var.manage_log_groups ? toset(["/aws-glue/jobs/output", "/aws-glue/jobs/error"]) : toset([])

  name              = each.key
  retention_in_days = var.log_retention_days
}
