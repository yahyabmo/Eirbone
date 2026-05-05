## scenario 1 
* dans le terminal 1 :
`make run CONFIG=Config.ini (seeder)`

* dans le terminal 2 :
`make run CONFIG=Config2.ini (leecher)`





- generer un fichier de dans "shared" : 
`dd if=/dev/zero of=fichier.bin bs=1M count=10`

 

- le SEEDER peut partager les deux fichier dans le dossier shared:
 "test.txt", "fichier.bin"


- le LEECHER va chercher les deux fichiers pour les telecharger.


- les fichiers sont telechargés et existent dans le dossier "shared2" du leecher.






