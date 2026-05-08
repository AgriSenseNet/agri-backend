from locust import HttpUser, task, between


class FarmerUser(HttpUser):
    wait_time = between(1, 3)

    @task(3)
    def view_sensors(self):
        self.client.get("/api/sensors/")

    @task(2)
    def view_irrigation_zones(self):
        self.client.get("/api/irrigation/zones")

    @task(1)
    def check_health(self):
        self.client.get("/health")

    @task(1)
    def toggle_irrigation(self):
        self.client.post("/api/irrigation/trigger", json={"zone_id": 1})

