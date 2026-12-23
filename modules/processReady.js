const notifyReady = (send = process.send) => {
  if (typeof send === 'function') {
    send('ready');
  }
};

module.exports = {
  notifyReady
};
