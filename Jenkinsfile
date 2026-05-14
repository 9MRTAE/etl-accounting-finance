skipRemainingStages = false
pipeline {
    agent any

    environment {
            REGISTORY_URL = "https://asia-southeast1-docker.pkg.dev"
            IMAGE_NAME = "<YOUR_REGISTRY>/<YOUR_PROJECT>/prefect_v3/etl/etl-accounting-finance   // [SCRUBBED] replace with your Docker registry path"
            DOCKER_CREDENTIALS_ID = 'artifacts-registory-file'
            NAME_REPO = 'etl-accounting-finance'
            TAG = setGitBranchName()
            BRANCH_NAME = getGitBranchName()
            PREFECT__BACKEND="server"
            PREFECT__SERVER__ENDPOINT="http://<PREFECT_SERVER_HOST>   // [SCRUBBED] replace with your Prefect server URL"

        }

    tools {
            maven 'Maven_3_6_3'  
        }
    stages{
        stage('Who am i'){
            steps {
                sh 'whoami'
            }
        }

        stage('check'){
            steps {
                sh 'echo $JOB_NAME'
                sh 'echo $WORKSPACE'
            }
        }

        stage('Code Analysis with SonarQube') {
            when {
                anyOf { branch 'develop'; branch 'main'; tag "*" } 
                }
            steps {
                withCredentials([string(credentialsId: 'SONAR_TOKEN', variable: 'SONAR_TOKEN')]) {
                    sh """
                        mvn clean verify sonar:sonar                                         -Dsonar.host.url=${SONAR_HOST_URL}                                         -Dsonar.projectKey=${NAME_REPO}                                         -Dsonar.branch.target=${BRANCH_NAME}                                         -Dsonar.login=${SONAR_TOKEN}
                    """
                }
            }
        }

        stage('Check Branch start'){
                steps {
                    script {
                        echo "Start pipeline from: ${BRANCH_NAME}"
                        if (BRANCH_NAME in ['main', 'develop', 'production'] || env.GIT_TAG) {
                            currentBuild.result = 'SUCCESS'
                            def skipRemainingStages = true
                        }
                    }
                }
            }

        stage('Set Tags Name') {
                when { 
                    anyOf { branch 'develop'; branch 'main' } 
                    }
                steps {
                        sh 'echo ${IMAGE_NAME}:${TAG}'
                }
        }
        
        stage('Build') {
                when { 
                    anyOf { branch 'develop'; branch 'main' } 
                    }
                steps {
                withCredentials([
                    file(credentialsId: DOCKER_CREDENTIALS_ID, variable: 'GCR_KEY'),
                    string(credentialsId: 'NPM_TOKEN', variable: 'NPM_TOKEN')
                ]) {
                        sh "cat $GCR_KEY | docker login -u _json_key --password-stdin $REGISTORY_URL"
                        sh "docker build --build-arg NPM_TOKEN=${NPM_TOKEN} -t ${IMAGE_NAME}:${TAG} ."}
                }
        }


        stage('Push') {
            when { anyOf { branch 'develop'; branch 'main' } }
            steps {
                withCredentials([file(credentialsId: DOCKER_CREDENTIALS_ID, variable: 'GCR_KEY')]) {
                        sh "cat $GCR_KEY | docker login -u _json_key --password-stdin $REGISTORY_URL"
                        sh "docker push ${IMAGE_NAME}:${TAG}"
                    }
            }
        }

        stage('Run Prefect in Docker') {
            when { anyOf { branch 'develop'; branch 'main' } }
            steps {
                script {                   
                    sh """
                    export IMAGE_TAG=${IMAGE_NAME}:${TAG}
                    echo \$IMAGE_TAG
                    docker run --rm \
                        -e PREFECT__BACKEND=server \
                        -e PREFECT__SERVER__ENDPOINT=${PREFECT__SERVER__ENDPOINT} \
                        -e CI_COMMIT_BRANCH=${BRANCH_NAME} \
                        -e IMAGE_TAG=${IMAGE_NAME}:${TAG} \
                        ${IMAGE_NAME}:${TAG} \
                        bash -c "
                            prefect create project --skip-if-exists '${env.GIT_BRANCH}' &&
                            prefect register --project '${env.GIT_BRANCH}' --path ./flows --label 'kubernetes-agent'
                        "
                    """
                }
            }
        }

        stage('Remove Images') {
            when { anyOf { branch 'develop'; branch 'main' } }
            steps {
                sh "docker rmi -f ${IMAGE_NAME}:${TAG}"
            }
        }


        }
    }

def getGitBranchName() {
        def branch_name = GIT_BRANCH
        def commitSha = GIT_COMMIT.take(8)
        if (branch_name.contains("origin/")) {
            branch_name = branch_name.split("origin/")[1]
        }
        return branch_name
    }

def setGitBranchName() {
    def branch_name = GIT_BRANCH
    def commitSha = GIT_COMMIT.take(8)
    if (branch_name.contains("origin/")) {
        branch_name = branch_name.split("origin/")[1]
    }
    
    return "${branch_name}-${commitSha}"
}
