# Доказательства выполнения проекта

## Структура директории
- `01-cluster-initial-state.txt` - Состояние кластера до теста
- `02-hpa-initial.txt` - Конфигурация HPA
- `03-service-logs-initial.txt` - Логи сервиса (начальные)
- `04-analytics-initial.json` - Статистика аналитики до нагрузки
- `05-cluster-final-state.txt` - Состояние кластера после теста  
- `06-hpa-final.txt` - HPA после масштабирования
- `07-scaling-events.txt` - События автомасштабирования
- `08-resource-usage.txt` - Использование CPU/памяти
- `09-analytics-final.json` - Статистика после нагрузки
- `10-prometheus-metrics.txt` - Метрики Prometheus
- `11-service-logs-final.txt` - Логи после теста
- `12-final-report.md` - Итоговый отчет

## Как проверить работу
1. Запустите port-forward: `kubectl port-forward svc/go-service 18080:8080`
2. Проверьте endpoints:
   - `curl http://localhost:18080/` - описание сервиса
   - `curl http://localhost:18080/stats` - статистика аналитики
   - `curl http://localhost:18080/metrics` - метрики Prometheus
3. Отправьте тестовые данные:
   ```powershell
   $body = '{"device_id":"test","cpu":0.5,"rps":100}'
   curl -X POST http://localhost:18080/metric -H "Content-Type: application/json" -d $body