import os
import warnings
import pika

warnings.filterwarnings("ignore", category=DeprecationWarning)

FILA_PEDIDOS = "fila_pedidos_delivery"
RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")

def publicar_pedido(canal, numero_pedido: int, descricao: str) -> None:
    mensagem = f"Pedido #{numero_pedido}: {descricao}"
    canal.basic_publish(
        exchange="",
        routing_key=FILA_PEDIDOS,
        body=mensagem.encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
        ),
    )
    print(f"[PRODUTOR] Enviado para '{FILA_PEDIDOS}' -> {mensagem}")

def main() -> None:
    parametros = pika.ConnectionParameters(host=RABBIT_HOST)
    conexao = pika.BlockingConnection(parametros)
    canal = conexao.channel()

    canal.queue_declare(queue=FILA_PEDIDOS, durable=True)

    print(f"[PRODUTOR] Conectado ao RabbitMQ em '{RABBIT_HOST}' | Fila: '{FILA_PEDIDOS}'")
    print("[PRODUTOR] Digite a descricao de um pedido e aperte ENTER para enviar.")
    print("[PRODUTOR] Dica: digite 'lote 4.' para enviar 4 pedidos de teste, ou 'sair' para encerrar.")

    contador = 1

    try:
        while True:
            entrada = input("\nNovo pedido > ").strip()

            if not entrada:
                continue

            if entrada.lower() in ("sair", "exit", "quit"):
                print("[PRODUTOR] Encerrando o produtor...")
                break

            if entrada.lower().startswith("lote"):
                partes = entrada.split()
                quantidade = int(partes[1]) if len(partes) > 1 and partes[1].isdigit() else 4
                itens_exemplo = [
                    "Hamburguer artesanal + batata",
                    "Pizza calabresa",
                    "Combo sushi 20 pecas",
                    "Wrap de frango + suco",
                    "Lasanha bolonhesa",
                    "Acai na tigela 700ml",
                ]
                for i in range(quantidade):
                    item = itens_exemplo[i % len(itens_exemplo)]
                    publicar_pedido(canal, contador, item)
                    contador += 1
                continue

            publicar_pedido(canal, contador, entrada)
            contador += 1
    
    except KeyboardInterrupt:
        print("\n[PRODUTOR] Interrompido via CTRL+C.")
    finally:
        if conexao.is_open:
            conexao.close()
        print("[PRODUTOR] Conexão encerrada.")

if __name__ == "__main__":
    main()