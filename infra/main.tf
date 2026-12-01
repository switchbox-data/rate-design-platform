terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# Get latest Ubuntu 22.04 LTS AMI
data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd/ubuntu-jammy-22.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

# Get default VPC if not specified
data "aws_vpc" "default" {
  count   = var.vpc_id == "" ? 1 : 0
  default = true
}

data "aws_vpc" "selected" {
  count = var.vpc_id != "" ? 1 : 0
  id    = var.vpc_id
}

locals {
  vpc_id = var.vpc_id != "" ? var.vpc_id : data.aws_vpc.default[0].id
  vpc_cidr = var.vpc_id != "" ? data.aws_vpc.selected[0].cidr_block : data.aws_vpc.default[0].cidr_block
  allowed_cidr = length(var.allowed_cidr_blocks) > 0 ? var.allowed_cidr_blocks : [local.vpc_cidr]
}

# Get availability zones
data "aws_availability_zones" "available" {
  state = "available"
}

# Get subnet if specified, otherwise get default subnet
data "aws_subnet" "selected" {
  count = var.subnet_id != "" ? 1 : 0
  id    = var.subnet_id
}

data "aws_subnets" "default" {
  count = var.subnet_id == "" ? 1 : 0
  filter {
    name   = "vpc-id"
    values = [local.vpc_id]
  }
}

# Get the default subnet details to ensure AZ matches
data "aws_subnet" "default" {
  count = var.subnet_id == "" ? 1 : 0
  id    = data.aws_subnets.default[0].ids[0]
}

locals {
  subnet_id = var.subnet_id != "" ? var.subnet_id : data.aws_subnets.default[0].ids[0]
  # Always get AZ from the actual subnet being used (selected or default)
  availability_zone = var.subnet_id != "" ? data.aws_subnet.selected[0].availability_zone : data.aws_subnet.default[0].availability_zone
}

# IAM role for EC2 instance
resource "aws_iam_role" "ec2_role" {
  name = "${var.project_name}-ec2-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ec2.amazonaws.com"
        }
      }
    ]
  })

  tags = {
    Name = "${var.project_name}-ec2-role"
  }
}

# IAM policy for Systems Manager (SSM) - allows instance to register with SSM
resource "aws_iam_role_policy" "ssm_managed_instance" {
  name = "${var.project_name}-ssm-managed-instance"
  role = aws_iam_role.ec2_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "ssm:UpdateInstanceInformation",
          "ssmmessages:CreateControlChannel",
          "ssmmessages:CreateDataChannel",
          "ssmmessages:OpenControlChannel",
          "ssmmessages:OpenDataChannel"
        ]
        Resource = "*"
      }
    ]
  })
}

# Attach AWS managed policy for SSM (required for SSM commands to work)
resource "aws_iam_role_policy_attachment" "ssm_managed_instance_core" {
  role       = aws_iam_role.ec2_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# IAM policy for S3 access
resource "aws_iam_role_policy" "s3_access" {
  count = var.enable_s3_access ? 1 : 0
  name  = "${var.project_name}-s3-access"
  role  = aws_iam_role.ec2_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          "arn:aws:s3:::${var.s3_bucket_name}",
          "arn:aws:s3:::${var.s3_bucket_name}/*"
        ]
      }
    ]
  })
}

# IAM instance profile
resource "aws_iam_instance_profile" "ec2_profile" {
  name = "${var.project_name}-ec2-profile"
  role = aws_iam_role.ec2_role.name

  tags = {
    Name = "${var.project_name}-ec2-profile"
  }
}

# Security group
resource "aws_security_group" "ec2_sg" {
  name        = "${var.project_name}-sg"
  description = "Security group for ${var.project_name} EC2 instance"
  vpc_id      = local.vpc_id

  ingress {
    description = "SSH from VPC"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = local.allowed_cidr
  }

  egress {
    description = "Allow all outbound traffic"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project_name}-sg"
  }
}

# Look up the persistent EBS data volume by tag. The volume is created once
# (via `just create-volume`) and never destroyed by teardown — it outlives
# individual instances and persists home directories and shared data across
# setup/teardown cycles. Using a data source instead of a resource ensures
# that losing the local terraform.tfstate never triggers accidental recreation.
data "aws_ebs_volume" "data" {
  filter {
    name   = "tag:Name"
    values = ["${var.project_name}-data"]
  }

  filter {
    name   = "tag:Persistent"
    values = ["true"]
  }

  filter {
    name   = "status"
    values = ["available", "in-use"]
  }
}

# Read and template user-data script
locals {
  user_data = templatefile("${path.module}/user-data.sh", {
    s3_bucket_name = var.s3_bucket_name
    s3_mount_path  = var.s3_mount_path
    # Embedded verbatim so first boot and `just dev-setup` run the same installer.
    ollama_install_script = file("${path.module}/install-ollama.sh")
  })
}

# EC2 instance
resource "aws_instance" "main" {
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.instance_type
  availability_zone      = local.availability_zone
  vpc_security_group_ids = [aws_security_group.ec2_sg.id]
  subnet_id              = local.subnet_id
  iam_instance_profile   = aws_iam_instance_profile.ec2_profile.name
  user_data_base64       = base64gzip(local.user_data)

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_size
    encrypted   = true
  }

  # Prevent Terraform from replacing the instance when Canonical publishes a
  # newer Ubuntu AMI.  The data.aws_ami lookup always resolves to the latest
  # image, so without this guard any `terraform apply` (or `-target` that
  # pulls in the instance as a dependency) would destroy and recreate the
  # instance — losing the root volume, breaking mounts, and requiring a full
  # dev-login rebuild.  Upgrade the AMI intentionally with:
  #   terraform taint aws_instance.main && terraform apply
  lifecycle {
    ignore_changes = [ami, user_data_base64]
  }

  tags = {
    Name    = var.project_name
    Project = var.project_name
    ManagedBy = "terraform"
  }
}

# Attach EBS volume to instance
resource "aws_volume_attachment" "data" {
  device_name = "/dev/sdf"
  volume_id   = data.aws_ebs_volume.data.id
  instance_id = aws_instance.main.id
}

# Auto-stop instance after sustained idle CPU (saves cost when no one is using it).
# Long-running jobs (CAIRO, data processing) keep CPU above the threshold and
# prevent the alarm from firing.
resource "aws_cloudwatch_metric_alarm" "idle_stop" {
  alarm_name          = "${var.project_name}-idle-stop"
  alarm_description   = "Stop instance after ${var.idle_minutes} min of CPU below ${var.idle_cpu_threshold}%"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = var.idle_minutes / 5
  datapoints_to_alarm = var.idle_minutes / 5
  treat_missing_data  = "notBreaching"
  metric_name         = "CPUUtilization"
  namespace           = "AWS/EC2"
  period              = 300
  statistic           = "Average"
  threshold           = var.idle_cpu_threshold
  alarm_actions       = ["arn:aws:automate:${var.aws_region}:ec2:stop"]

  dimensions = {
    InstanceId = aws_instance.main.id
  }

  tags = {
    Name    = "${var.project_name}-idle-stop"
    Project = var.project_name
  }
}
