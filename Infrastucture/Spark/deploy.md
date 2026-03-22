# Развертывание приложения в Kubernetes

## 1. Создание namespace
Создайте новый namespace для вашего приложения:
bash
kubectl create namespace spark

## 2. Добавление deployment и service
Примените манифест для развертывания и сервиса:
bash
kubectl apply -f spark.yaml -n spark

## 3. Проверка подов
Проверьте статус подов в созданном namespace:
bash
kubectl get pods -n spark

## 4. Поиск токена
Получите логи конкретного пода, чтобы найти токен:
bash
kubectl logs <podName> -n spark
Замените <podName> на имя вашего пода.

## 5. Проброс туннеля
Пробросьте порт для доступа к сервису:
bash
kubectl port-forward svc/spark-jupyter-service -n spark 8888:8888