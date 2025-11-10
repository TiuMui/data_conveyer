import asyncio as asn
from random import uniform

from constants import TOTAL_ITEMS, WORKERS_COUNT


async def generate_data(output_queue, items_count, counters, locks):
    """Имитирует получение сырых данных."""

    for item_id in range(items_count):
        item = {'id': item_id, 'status': 'raw'}

        await asn.sleep(uniform(0, 0.5))
        print(f'[ГЕНЕРАТОР] Сгенерированы данные: {item}')
        async with locks.get('raw_data'):
            counters['raw_data'] += 1

        await output_queue.put(item)


async def process_data(worker_id, input_queue, output_queue, counters, locks):
    """Обрабатывает сырые данные."""

    while True:
        item = await input_queue.get()

        await asn.sleep(uniform(0.1, 1.0))
        item['status'] = 'processed'
        print(f'[ОБРАБОТЧИК {worker_id}] Обработаны данные: {item}')
        async with locks.get('processed_data'):
            counters['processed_data'] += 1

        await output_queue.put(item)


async def aggregate_results(input_queue, items_count, counters, locks):
    """Выводит на экран обрабортанные данные."""

    for _ in range(items_count):
        item = await input_queue.get()
        print(f'[АГРЕГАТОР] Получен результат: {item}')
        async with locks.get('aggregate_data'):
            counters['aggregate_data'] += 1


def report_creator(counters):
    """Создает отчет и выводит его на экран."""

    print('\n--- ОТЧЕТ ВЫПОЛНЕНИЯ ОБРАБОТКИ ДАННЫХ ---')
    messages = [f"\t-Сгенерировано данных: {counters.get('raw_data')}",
                f"\t-Обработано данных: {counters.get('processed_data')}",
                f"\t-Выведено данных: {counters.get('aggregate_data')}"]
    for message in messages:
        print(message)

    if all(value == TOTAL_ITEMS for value in counters.values()):
        print('--- ПРОГРАММА ОБРАБОТАЛА ВСЕ ДАННЫЕ ---')
    else:
        print('--- НЕ ВСЕ ДАННЫЕ БЫЛИ ОБРАБОТАНЫ ---')


async def main():
    """Запускает, координирует и завершает конвейер."""

    counters = {
        'raw_data': 0,
        'processed_data': 0,
        'aggregate_data': 0
    }

    locks = {
        'raw_data': asn.Lock(),
        'processed_data': asn.Lock(),
        'aggregate_data': asn.Lock()
    }

    raw_data_queue = asn.Queue()
    processed_data_queue = asn.Queue()

    agregator_task = asn.create_task(
        aggregate_results(
            input_queue=processed_data_queue,
            items_count=TOTAL_ITEMS,
            counters=counters,
            locks=locks
        )
    )

    worker_tasks = []
    for id in range(WORKERS_COUNT):
        task = asn.create_task(
            process_data(
                worker_id=id,
                input_queue=raw_data_queue,
                output_queue=processed_data_queue,
                counters=counters,
                locks=locks
            )
        )
        worker_tasks.append(task)

    await generate_data(
        output_queue=raw_data_queue,
        items_count=TOTAL_ITEMS,
        counters=counters,
        locks=locks
    )

    await agregator_task

    for task in worker_tasks:
        task.cancel()

    await asn.gather(*worker_tasks, return_exceptions=True)

    report_creator(counters)


if __name__ == '__main__':
    asn.run(main())
