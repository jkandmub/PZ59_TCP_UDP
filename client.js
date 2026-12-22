"use strict";

const net = require("node:net");
const dgram = require("node:dgram");

const HOST = "127.0.0.1";
const TCP_PORT = 41159;
const UDP_PORT = 41160;

const messages = Array.from(
  { length: 8 },
  (_, index) => String(index + 1).padStart(2, "0") + "|Сообщение_" + (index + 1),
);

function sendTcp(items) {
  return new Promise((resolve, reject) => {
    const acknowledgements = new Set();
    const socket = net.createConnection({ host: HOST, port: TCP_PORT });
    let buffer = "";

    socket.setEncoding("utf8");
    socket.setTimeout(3000);

    socket.on("connect", () => {
      // TODO 1: отправляем каждое сообщение, завершая переводом строки
      for (const message of items) {
        socket.write(message + "\n");
      }
    });

    socket.on("data", (chunk) => {
      buffer += chunk; // накапливаем, а не перезаписываем
      let index;
      while ((index = buffer.indexOf("\n")) !== -1) {
        const line = buffer.slice(0, index).trim();
        buffer = buffer.slice(index + 1);
        if (line.startsWith("ACK|")) {
          acknowledgements.add(line.slice(4));
        }
      }
      if (acknowledgements.size === items.length) socket.end();
    });

    socket.on("end", () => resolve(acknowledgements.size));
    socket.on("timeout", () =>
      socket.destroy(new Error("TCP: превышено ожидание")),
    );
    socket.on("error", reject);
  });
}

function sendUdp(items) {
  return new Promise((resolve, reject) => {
    const socket = dgram.createSocket("udp4");
    const acknowledgements = new Set();

    socket.on("message", (buffer) => {
      const line = buffer.toString("utf8");
      if (line.startsWith("ACK|")) {
        acknowledgements.add(line.slice(4));
      }
    });

    socket.on("error", reject);

    socket.bind(0, HOST, () => {
      // TODO 2: отправляем все сообщения через socket.send()
      for (const message of items) {
        const packet = Buffer.from(message + "\n", "utf8");
        socket.send(packet, UDP_PORT, HOST);
      }

      // ждём часть подтверждений (часть могла "потеряться")
      setTimeout(() => {
        socket.close();
        resolve(acknowledgements.size);
      }, 1200);
    });
  });
}

async function main() {
  const tcp = await sendTcp(messages);
  const udp = await sendUdp(messages);

  // TODO 3: сколько сообщений осталось без подтверждения
  const tcpMissing = messages.length - tcp;
  const udpMissing = messages.length - udp;

  // TODO 4: итоговый вывод и пояснение
  console.log(`TCP: ${tcpMissing}/${messages.length}`);
  console.log(`UDP: ${udpMissing}/${messages.length}`);
  console.log(
    "TCP — соединение с подтверждением доставки: сервер получил все сообщения " +
      "и ответил на каждое, неподтверждённых нет. UDP — дейтаграммы без " +
      "гарантий доставки: часть пакетов могла потеряться или не дойти, поэтому " +
      "часть ACK не пришла. Именно так ведёт себя протокол UDP в реальной сети.",
  );
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
