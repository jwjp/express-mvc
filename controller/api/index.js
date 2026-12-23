const express = require('express');
const router = express.Router();

/* GET '/api' */
router.get('/', function(req, res) {
  res.success('Success', {
    message: 'API is working'
  });
});

module.exports = router;
