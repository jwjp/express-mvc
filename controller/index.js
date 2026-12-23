const express = require('express');
const router = express.Router();
const { renderHome } = require('../modules/authPages');

router.get('/', (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.type('html').send(renderHome({
    username: req.session?.username || '',
    role: req.session?.role || ''
  }));
});

module.exports = router;
