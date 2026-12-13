# A monthly cost budget for the whole account. Account-wide on purpose: a forgotten NAT gateway or
# a test EC2 instance is exactly what you want to hear about, and it would not carry our tags.
#
# Budgets ALERT, they do not stop spending. The hard limits are elsewhere: the Athena scan cap,
# lifecycle rules, and `terraform destroy`. AWS refreshes billing data a few times a day, so an
# alert can arrive hours after the spend.
resource "aws_budgets_budget" "monthly" {
  name         = "${local.name_prefix}-monthly-cost"
  budget_type  = "COST"
  limit_amount = format("%.2f", var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  # 50%, 80%, 100% of actual spend.
  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.budget_alert_email]
    }
  }

  # Forecast to exceed the budget by month end: the early warning.
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_alert_email]
  }
}
