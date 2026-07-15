import yaml

with open('docker-compose.yml') as f:
    data = yaml.safe_load(f)

services = data.get('services', {})
assert len(services) >= 4, f'expected >=4 services, got {len(services)}'
print('Services:', list(services.keys()))

for name in ['postgres', 'mongo', 'neo4j']:
    assert name in services, f'{name} service missing'
    assert 'healthcheck' in services[name], f'{name} missing healthcheck'
    print(f'{name}: healthcheck OK ->', services[name]['healthcheck']['test'])

app = services.get('event-router')
assert app, 'event-router service missing'
assert 'depends_on' in app, 'event-router missing depends_on'
for db in ['postgres', 'mongo', 'neo4j']:
    cond = app['depends_on'][db]['condition']
    assert cond == 'service_healthy', f'{db} depends_on condition wrong: {cond}'
    print(f'event-router depends_on {db}: {cond}')

print('docker-compose.yml validation PASSED')
