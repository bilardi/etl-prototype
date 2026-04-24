variable "name" {
  type = string
}

variable "role_arn" {
  type = string
}

variable "script_s3_uri" {
  type = string
}

variable "wheel_s3_uri" {
  type = string
}

variable "default_arguments" {
  type    = map(string)
  default = {}
}

variable "glue_version" {
  type    = string
  default = "5.0"
}

variable "worker_type" {
  type    = string
  default = "G.1X"
}

variable "number_of_workers" {
  type    = number
  default = 2
}

variable "max_retries" {
  type    = number
  default = 0
}

variable "timeout" {
  type    = number
  default = 60
}

variable "job_type" {
  description = "glueetl for batch, gluestreaming for streaming"
  type        = string
  default     = "glueetl"
  validation {
    condition     = contains(["glueetl", "gluestreaming"], var.job_type)
    error_message = "job_type must be 'glueetl' or 'gluestreaming'."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}
