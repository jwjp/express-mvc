const express = require('express');
const router = express.Router();

router.get('/', (req, res) => {
  res.success('Success', { status: 'ok' });
});

module.exports = router;
