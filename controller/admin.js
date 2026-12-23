const express = require('express');
const router = express.Router();
const { requireRoleAlways } = require('../middleware/authorization');
const { renderAdmin } = require('../modules/authPages');

router.get('/', requireRoleAlways('admin'), (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.type('html').send(renderAdmin({
    username: req.session?.username || '',
    role: req.session?.role || ''
  }));
});

module.exports = router;
