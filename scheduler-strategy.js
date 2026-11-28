/** A scheduling strategy provides an ordering over eligible job candidates. */
export function schedulerOrder(strategy, trustedFields) {
  const { priority, size, sequence, waiting } = trustedFields;
  const fifo = 'available_at,created_at,' + sequence;
  switch (strategy) {
    case 'fifo': return fifo;
    case 'priority': return priority + ' DESC,' + fifo;
    case 'aging': return '(' + priority + '+(' + waiting + ')/60000) DESC,' + fifo;
    case 'best-fit': return size + ' DESC,' + priority + ' DESC,' + fifo;
    default: throw new Error('Invalid scheduler strategy: ' + strategy);
  }
}
