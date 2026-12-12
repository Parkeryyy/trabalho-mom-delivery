import os
import sys
import time
import pika

FILA_PEDIDOS = "fila_pedidos_delivery"
RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
TEMPO_PREPARO_SEG = float(os.getenv("TEMPO_PREPARO_SEG", "4"))

def obter_id_consumidor():
    if len(sys.argv) > 1 and sys.argv[1].strip():
        return sys.argv[1].strip()
    return os.getenv("CONSUMER_ID", "consumidor-1")

def processar_pedido(ch, method, properties, body, consumidor_id: str) -> None:
    pedido = body.decode('utf-8', errors="replace")
    print(f"[{consumidor_id}] Pedido recebido: {pedido} | Aguardando {TEMPO_PREPARO_SEG}s para concluir...")

    try:
        time.sleep(TEMPO_PREPARO_SEG)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        print(f"[{consumidor_id}] Concluiu e confirmou (ACK) : {pedido}")
    except Exception as erro:
        print(f"[{consumidor_id}] Erro ao processar '{pedido}': {erro}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def main() -> None:
    consumidor_id = obter_id_consumidor()
    parametros = pika.ConnectionParameters(host=RABBIT_HOST)
    conexao = pika.BlockingConnection(parametros)
    canal = conexao.channel()
    canal.queue_declare(queue=FILA_PEDIDOS, durable=True)
    canal.basic_qos(prefetch_count=1)

    print(f"[{consumidor_id}] Conectado ao RabbitMQ em '{RABBIT_HOST}'. Aguardando mensagem em '{FILA_PEDIDOS}'...")
    print(f"[{consumidor_id}] Pressione CTRL+C para encerrar.")

    canal.basic_consume(
        queue=FILA_PEDIDOS,
        on_message_callback=lambda ch, method, props, body: processar_pedido(ch, method, props, body, consumidor_id),
        auto_ack=False
    )
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        print(f"[{consumidor_id}] Interrompido manualmente (CTRL+C). Fechando conexão...")
        try:
            canal.stop_consuming()
        except Exception:
            pass
        if conexao.is_open:
            conexao.close()

if __name__ == "__main__":
    main()