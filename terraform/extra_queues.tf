# Optional extra queues next to the main one, each with its own instance types and limit, and the
# same AMI, launch template and roles. Use one to keep small jobs on small instances (after a burst
# of mid-sized jobs, the main queue's "optimal" can start one large instance and keep it while small
# jobs keep arriving), or to give big jobs their own queue. In terraform.tfvars:
#
#   extra_queues = {
#     small = { instance_types = ["c6i.large", "c6i.xlarge", "c6i.2xlarge", "m6i.large", "m6i.xlarge", "m6i.2xlarge"] }
#     big   = { instance_types = ["c6i.16xlarge", "c6i.24xlarge", "r6i.16xlarge"], max_vcpus = 384 }
#   }
#
# makes <name>-small-queue and <name>-big-queue. Send rules there with
# resources: batch_queue="<name>-big-queue" (or set-resources in the profile). Entries can be added
# or removed later, with no jobs running; the plan should create or delete only that entry's
# compute environment and queue. The default is an empty map, which creates nothing.

variable "extra_queues" {
  description = "More EC2 queues, named <name>-<key>-queue: key => instance types, max vCPUs, and Spot or not."
  type = map(object({
    instance_types = list(string)
    max_vcpus      = optional(number, 256)
    spot           = optional(bool, false) # instances from AWS's spare capacity (can be taken back)
  }))
  default = {}

  validation {
    condition     = alltrue([for k in keys(var.extra_queues) : can(regex("^[a-z0-9][a-z0-9-]{0,30}$", k))])
    error_message = "extra_queues keys become part of the queue's name: lowercase letters, digits and hyphens only, up to 31 characters."
  }
  validation {
    condition     = alltrue([for k, q in var.extra_queues : length(q.instance_types) > 0])
    error_message = "every extra queue needs at least one instance type."
  }
}

resource "aws_batch_compute_environment" "extra" {
  for_each     = var.extra_queues
  name_prefix  = "${var.name}-${each.key}-"
  type         = "MANAGED"
  state        = "ENABLED"
  service_role = var.batch_service_role_arn
  tags         = local.tags

  compute_resources {
    type = each.value.spot ? "SPOT" : "EC2"
    # as the main (or Spot) queue: Spot takes the cheapest pools least likely to be taken back
    allocation_strategy = each.value.spot ? "SPOT_PRICE_CAPACITY_OPTIMIZED" : "BEST_FIT_PROGRESSIVE"
    min_vcpus           = 0
    max_vcpus           = each.value.max_vcpus
    instance_type       = each.value.instance_types
    instance_role       = aws_iam_instance_profile.instance.arn
    subnets             = var.subnet_ids
    security_group_ids  = concat([aws_security_group.batch.id], var.extra_security_group_ids)
    tags                = local.tags

    ec2_configuration {
      image_type        = var.ecs_image_type
      image_id_override = var.ami_id
    }

    launch_template {
      launch_template_id = aws_launch_template.this.id
      version            = tostring(aws_launch_template.this.latest_version)
    }
  }

  depends_on = [
    aws_iam_role_policy_attachment.instance_ecs,
    aws_iam_role_policy_attachment.instance_extra,
  ]

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_batch_job_queue" "extra" {
  for_each = var.extra_queues
  name     = "${var.name}-${each.key}-queue"
  state    = "ENABLED"
  priority = 1
  tags     = local.tags

  compute_environment_order {
    order               = 1
    compute_environment = aws_batch_compute_environment.extra[each.key].arn
  }
}

output "extra_queue_names" {
  description = "The extra queues' names, for batch_queue."
  value       = [for q in aws_batch_job_queue.extra : q.name]
}
