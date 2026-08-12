#!/bin/bash
# Script de build y despliegue del microservicio actor-serverless.
#
# Requisitos previos:
#   - Java 11 y Maven instalados
#   - AWS CLI configurado (aws configure) con credenciales válidas
#   - AWS SAM CLI instalado (https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/install-sam-cli.html)
#
# Uso:
#   ./deploy.sh

set -e

echo "==> 1. Compilando y empaquetando el proyecto (fat-jar con Maven Shade)..."
mvn clean package

echo "==> 2. Validando la plantilla SAM..."
sam validate --template-file template.yaml

echo "==> 3. Empaquetando artefactos (sube el jar a un bucket S3 gestionado por SAM)..."
sam package \
  --template-file template.yaml \
  --output-template-file packaged.yaml \
  --resolve-s3

echo "==> 4. Desplegando el stack en AWS..."
sam deploy \
  --template-file packaged.yaml \
  --stack-name actor-serverless-stack \
  --capabilities CAPABILITY_IAM \
  --resolve-s3

echo "==> Despliegue finalizado. Consulta la URL del endpoint con:"
echo "    aws cloudformation describe-stacks --stack-name actor-serverless-stack --query \"Stacks[0].Outputs\""
