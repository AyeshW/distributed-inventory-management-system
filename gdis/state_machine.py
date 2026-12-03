class StateMachine:
    def __init__(self):
        self.stock = {}

    def apply(self, e):
        c = e.get("cmd")
        if c == "ADD_STOCK":
            self.stock[e["sku"]] = self.stock.get(e["sku"], 0) + e["qty"]
            return {"status": "OK"}
        if c == "BUY":
            if self.stock.get(e["sku"], 0) >= e["qty"]:
                self.stock[e["sku"]] -= e["qty"]
                return {"status": "OK"}
            return {"status": "OUT_OF_STOCK"}
        return {"status": "OK"}

    def get(self, sku):
        return self.stock.get(sku)