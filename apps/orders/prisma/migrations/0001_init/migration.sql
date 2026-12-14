-- CreateSchema
CREATE SCHEMA IF NOT EXISTS "public";

-- CreateEnum
CREATE TYPE "OrderStatus" AS ENUM ('PENDING', 'RESERVED', 'CONFIRMED', 'REJECTED', 'CANCELLED');

-- CreateTable
CREATE TABLE "product" (
    "sku" TEXT NOT NULL,
    "name" TEXT NOT NULL,
    "price_cents" INTEGER NOT NULL,

    CONSTRAINT "product_pkey" PRIMARY KEY ("sku")
);

-- CreateTable
CREATE TABLE "orders" (
    "id" UUID NOT NULL,
    "customer_id" TEXT NOT NULL,
    "idempotency_key" TEXT NOT NULL,
    "request_hash" TEXT NOT NULL,
    "status" "OrderStatus" NOT NULL,
    "reason" TEXT,
    "total_cents" INTEGER NOT NULL,
    "expires_at" TIMESTAMPTZ(3) NOT NULL,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "orders_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "order_item" (
    "order_id" UUID NOT NULL,
    "sku" TEXT NOT NULL,
    "quantity" INTEGER NOT NULL,
    "unit_price_cents" INTEGER NOT NULL,

    CONSTRAINT "order_item_pkey" PRIMARY KEY ("order_id","sku")
);

-- CreateTable
CREATE TABLE "outbox_event" (
    "seq" BIGSERIAL NOT NULL,
    "id" UUID NOT NULL,
    "topic" TEXT NOT NULL,
    "payload" JSONB NOT NULL,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "published_at" TIMESTAMPTZ(3),

    CONSTRAINT "outbox_event_pkey" PRIMARY KEY ("seq")
);

-- CreateTable
CREATE TABLE "inbox_message" (
    "consumer" TEXT NOT NULL,
    "message_id" UUID NOT NULL,
    "processed_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "inbox_message_pkey" PRIMARY KEY ("consumer","message_id")
);

-- CreateIndex
CREATE INDEX "orders_status_expires_at_idx" ON "orders"("status", "expires_at");

-- CreateIndex
CREATE UNIQUE INDEX "orders_customer_id_idempotency_key_key" ON "orders"("customer_id", "idempotency_key");

-- CreateIndex
CREATE UNIQUE INDEX "outbox_event_id_key" ON "outbox_event"("id");

-- AddForeignKey
ALTER TABLE "order_item" ADD CONSTRAINT "order_item_order_id_fkey" FOREIGN KEY ("order_id") REFERENCES "orders"("id") ON DELETE RESTRICT ON UPDATE CASCADE;


-- Hand-written: the relay reads only unpublished rows, in insert order.
CREATE INDEX "outbox_event_unpublished_idx" ON "outbox_event" ("seq") WHERE "published_at" IS NULL;

-- Catalogue: product data of the Aurelle demo (data/catalog.json).
INSERT INTO "product" ("sku", "name", "price_cents") VALUES
  ('mugs', 'Ceramic mugs', 2200),
  ('carafe', 'Glass carafe', 1900),
  ('walnut-board', 'Walnut chopping board', 2900),
  ('dinner-plates', 'Stoneware plates', 2400),
  ('cutlery', 'Steel cutlery', 1700),
  ('brass-lamp', 'Brass LED desk lamp', 5900),
  ('lantern-lamp', 'Paper lantern lamp', 3900),
  ('linen-cushion', 'Linen cushion', 2200),
  ('wool-throw', 'Wool throw', 5500),
  ('candle', 'Cedar candle', 1400),
  ('vase-01', 'Ceramic vase', 3200),
  ('notebooks', 'Linen notebook', 1200),
  ('brass-pen', 'Brass pen', 900),
  ('baskets', 'Woven baskets', 3400),
  ('planters', 'Terracotta planters', 1600),
  ('watering-can', 'Steel watering can', 1900),
  ('waffle-towels', 'Cotton waffle towels', 2700),
  ('wine-glasses', 'Wine glasses', 2200),
  ('oak-side-table', 'Oak side table', 8900),
  ('boucle-chair', 'Boucle lounge chair', 24900),
  ('wall-shelf', 'Oak wall shelf', 4500),
  ('bath-stool', 'Wooden bath stool', 4900),
  ('diffuser', 'Reed diffuser', 1800),
  ('amber-vase', 'Amber glass vase', 2500),
  ('bookends', 'Stone bookends', 2800),
  ('wireless-headphones', 'Wireless headphones', 6900),
  ('portable-speaker', 'Portable Bluetooth speaker', 3900),
  ('compact-keyboard', 'Compact wireless keyboard', 4900),
  ('wireless-mouse', 'Wireless mouse', 1900),
  ('usb-c-hub', 'USB-C hub', 3500),
  ('wireless-charging-pad', 'Wireless charging pad', 2400),
  ('power-bank', 'Travel power bank', 2900),
  ('phone-stand', 'Aluminium phone stand', 1500),
  ('desk-organizer', 'Desk organizer', 2300),
  ('laptop-sleeve', 'Felt laptop sleeve', 2600),
  ('canvas-tote', 'Canvas tote bag', 1400),
  ('compact-umbrella', 'Compact umbrella', 2100),
  ('travel-mug', 'Insulated travel mug', 2400),
  ('coffee-grinder', 'Manual coffee grinder', 3900),
  ('pour-over-dripper', 'Pour-over coffee dripper', 1800),
  ('digital-coffee-scale', 'Digital coffee scale', 2900),
  ('gooseneck-kettle', 'Gooseneck kettle', 4500),
  ('tea-infuser', 'Stainless steel tea infuser', 900),
  ('glass-food-box', 'Glass food container', 1600),
  ('kitchen-timer', 'Mechanical kitchen timer', 1200),
  ('garden-gloves', 'Cotton garden gloves', 1100),
  ('pruning-shears', 'Garden pruning shears', 2200),
  ('yoga-mat', 'Cork yoga mat', 4200);
