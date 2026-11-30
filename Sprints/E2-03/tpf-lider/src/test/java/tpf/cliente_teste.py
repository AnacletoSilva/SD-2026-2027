
import asyncio
import base64
import websockets

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization


async def main():

    uri = "ws://localhost:8765"

    replica_id = "replica-a"

    # Gerar par de chaves Ed25519
    private_key = Ed25519PrivateKey.generate()
    public_key = private_key.public_key()

    # Exportar chave pública no formato X.509 DER
    public_key_bytes = public_key.public_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    )

    public_key_b64 = base64.b64encode(
        public_key_bytes
    ).decode("ascii")

    async with websockets.connect(uri) as ws:

        print("Ligado ao PubSubHub!")

        # Primeiro registo
        token = "oybJNuH9QbbvWViToYjcXdLcRZQXrnv7J7AVpc_xEhI"

        ola = f"OLA;{replica_id};{public_key_b64};{token}"

        await ws.send(ola)

        desafio = await ws.recv()

        print("Desafio recebido:", desafio)

        parts = desafio.split(";")

        if len(parts) != 2 or parts[0] != "DESAFIO":
            print("Resposta de desafio inválida.")
            return

        nonce_b64 = parts[1]

        # Construir mensagem exatamente como definida no protocolo
        mensagem = (
            f"tpf-registo|{replica_id}|{nonce_b64}"
        ).encode("utf-8")

        # Assinar com a chave privada
        assinatura = private_key.sign(mensagem)

        assinatura_b64 = base64.b64encode(
            assinatura
        ).decode("ascii")

        # Enviar PROVA
        prova = f"PROVA;{replica_id};{assinatura_b64}"

        await ws.send(prova)

        resposta = await ws.recv()

        print("Resposta do servidor:", resposta)


asyncio.run(main())
