output "instance_id" {
  description = "EC2 instance ID"
  value       = aws_instance.main.id
}

output "instance_public_ip" {
  description = "Public IP address of the EC2 instance"
  value       = aws_instance.main.public_ip
}

output "instance_private_ip" {
  description = "Private IP address of the EC2 instance"
  value       = aws_instance.main.private_ip
}

output "ebs_volume_id" {
  description = "EBS volume ID for persistent data"
  value       = data.aws_ebs_volume.data.id
}

output "availability_zone" {
  description = "Availability zone of the instance"
  value       = aws_instance.main.availability_zone
}

output "connection_info" {
  description = "Connection information"
  value = {
    instance_id     = aws_instance.main.id
    public_ip      = aws_instance.main.public_ip
    private_ip     = aws_instance.main.private_ip
    availability_zone = aws_instance.main.availability_zone
  }
}

# Read by dev-setup.sh to configure the on-instance idle auto-stop.
output "idle_minutes" {
  description = "Minutes without activity before the instance stops itself"
  value       = var.idle_minutes
}

output "idle_cpu_threshold" {
  description = "Whole-machine CPU % that counts as activity"
  value       = var.idle_cpu_threshold
}
