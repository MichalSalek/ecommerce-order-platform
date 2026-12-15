-- A flash sale caps how many units of a SKU orders may take, decided in the order's own transaction.
CREATE TABLE "sale_quota" (
    "sku" TEXT NOT NULL,
    "units" INTEGER NOT NULL,
    "remaining" INTEGER NOT NULL,
    "open" BOOLEAN NOT NULL DEFAULT true,
    "updated_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "sale_quota_pkey" PRIMARY KEY ("sku"),
    CONSTRAINT "sale_quota_remaining_check" CHECK ("remaining" >= 0)
);

-- What each order took, so the units go back exactly once when the stock does.
CREATE TABLE "sale_claim" (
    "order_id" UUID NOT NULL,
    "sku" TEXT NOT NULL,
    "quantity" INTEGER NOT NULL,
    "returned_at" TIMESTAMPTZ(3),

    CONSTRAINT "sale_claim_pkey" PRIMARY KEY ("order_id","sku"),
    CONSTRAINT "sale_claim_order_id_fkey" FOREIGN KEY ("order_id") REFERENCES "orders"("id") ON DELETE RESTRICT ON UPDATE CASCADE
);
