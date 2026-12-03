def runCmd(String cmd) {
    if (isUnix()) {
        sh cmd
    } else {
        bat cmd
    }
}

pipeline {
    agent any

    parameters {
        choice(
            name: 'TERRAFORM_ACTION',
            choices: ['apply', 'destroy'],
            description: 'Select apply to provision/update AWS resources, or destroy to tear them down'
        )
        booleanParam(
            name: 'TRIGGER_STEP_FUNCTIONS',
            defaultValue: true,
            description: 'Trigger Step Functions ETL pipeline after Terraform apply'
        )
    }

    environment {
        AWS_DEFAULT_REGION = 'us-east-1'
        S3_BUCKET          = 'red-sdc'
    }

    stages {
        stage('Checkout GitHub Repo') {
            steps {
                checkout scm
            }
        }

        stage('Sync Glue Scripts to S3') {
            when {
                expression { params.TERRAFORM_ACTION == 'apply' }
            }
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'aws-credentials',
                    usernameVariable: 'AWS_ACCESS_KEY_ID',
                    passwordVariable: 'AWS_SECRET_ACCESS_KEY'
                )]) {
                    runCmd("aws s3 sync glue_scripts/ s3://${env.S3_BUCKET}/scripts/ --delete")
                    runCmd("aws s3 ls s3://${env.S3_BUCKET}/scripts/")
                }
            }
        }

        stage('Terraform Init & Validate') {
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'aws-credentials',
                    usernameVariable: 'AWS_ACCESS_KEY_ID',
                    passwordVariable: 'AWS_SECRET_ACCESS_KEY'
                )]) {
                    dir('terraform') {
                        runCmd('terraform init -input=false')
                        runCmd('terraform validate')
                    }
                }
            }
        }

        stage('Terraform Plan') {
            when {
                expression { params.TERRAFORM_ACTION == 'apply' }
            }
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'aws-credentials',
                    usernameVariable: 'AWS_ACCESS_KEY_ID',
                    passwordVariable: 'AWS_SECRET_ACCESS_KEY'
                )]) {
                    dir('terraform') {
                        runCmd('terraform plan -input=false -out=tfplan')
                    }
                }
            }
        }

        stage('Terraform Apply / Destroy') {
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'aws-credentials',
                    usernameVariable: 'AWS_ACCESS_KEY_ID',
                    passwordVariable: 'AWS_SECRET_ACCESS_KEY'
                )]) {
                    dir('terraform') {
                        script {
                            if (params.TERRAFORM_ACTION == 'apply') {
                                runCmd('terraform apply -input=false -auto-approve tfplan')
                            } else {
                                runCmd('terraform destroy -input=false -auto-approve')
                            }
                        }
                    }
                }
            }
        }

        stage('Trigger Step Functions Pipeline') {
            when {
                allOf {
                    expression { params.TERRAFORM_ACTION == 'apply' }
                    expression { params.TRIGGER_STEP_FUNCTIONS == true }
                }
            }
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'aws-credentials',
                    usernameVariable: 'AWS_ACCESS_KEY_ID',
                    passwordVariable: 'AWS_SECRET_ACCESS_KEY'
                )]) {
                    dir('terraform') {
                        script {
                            def smArn = isUnix()
                                ? sh(script: 'terraform output -raw state_machine_arn', returnStdout: true).trim()
                                : bat(script: '@terraform output -raw state_machine_arn', returnStdout: true).trim()
                            echo "Starting Step Functions execution: ${smArn}"
                            runCmd("aws stepfunctions start-execution --state-machine-arn \"${smArn}\" --region ${env.AWS_DEFAULT_REGION}")
                        }
                    }
                }
            }
        }
    }

    post {
        success {
            echo "CI/CD Pipeline succeeded for action: ${params.TERRAFORM_ACTION}"
        }
        failure {
            echo "CI/CD Pipeline failed during ${params.TERRAFORM_ACTION}. Inspect Jenkins console output."
        }
    }
}