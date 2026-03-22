# Развертывание Clickhouse в Kubernetes

## 1. Добавление файла namespace
Создайте новый namespace для вашего приложения:
bash
kubectl apply namespace.yaml

## 2. Добавление configMap
Примените манифест для конфигурации:
bash
kubectl apply -f config.yaml -n clickhouse

## 3. Создание класса-хранилище
Примените манифест для класса
bash
kubectl apply -f storage.yaml -n clickhouse

## 4. Создание pvc
Примените манифест для pvc:
bash
kubectl apply -f pvc.yaml -n clickhouse

## 5. Добавление секретов
Примените манифест secret:
bash
kubectl apply -f secret.yaml -n clickhouse

## 6. Добавление deployment
Примените манифест deployment:
bash
kubectl apply -f deployment.yaml -n clickhouse

## 7. Добавление service
Примените манифест service:
bash
kubectl apply -f service.yaml -n clickhouse